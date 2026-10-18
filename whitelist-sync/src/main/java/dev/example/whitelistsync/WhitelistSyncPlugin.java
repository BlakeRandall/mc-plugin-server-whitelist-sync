package dev.example.whitelistsync;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

import org.bukkit.Bukkit;
import org.bukkit.OfflinePlayer;
import org.bukkit.command.Command;
import org.bukkit.command.CommandSender;
import org.bukkit.configuration.file.FileConfiguration;
import org.bukkit.plugin.java.JavaPlugin;
import org.bukkit.scheduler.BukkitTask;

import dev.example.sync.store.StoreException;
import dev.example.sync.store.StoreRegistry;
import dev.example.sync.store.StoreSettings;
import dev.example.sync.store.SyncEntry;
import dev.example.sync.store.SyncStore;

/**
 * Shared whitelist synchronization.
 *
 * Bukkit whitelist reads and writes happen on the main server thread. Database
 * operations run on a dedicated single worker thread, through the
 * backend-neutral {@link SyncStore}; the concrete database is chosen by
 * {@code database-type} in config.yml.
 */
public final class WhitelistSyncPlugin extends JavaPlugin {

    private final AtomicBoolean cycleRunning = new AtomicBoolean(false);
    private final AtomicLong lastSuccessfulSync = new AtomicLong(0L);
    private final StoreRegistry storeRegistry = StoreRegistry.withDefaults();

    private volatile Set<UUID> lastAppliedSharedSnapshot;
    private volatile String lastError = "Not connected yet";
    private volatile SyncStore store;
    private volatile boolean storeInitialized;

    private ExecutorService databaseExecutor;
    private BukkitTask pollTask;

    private String serverId;
    private int intervalSeconds;
    private boolean verbose;
    private String startupMode;
    private int dbBatchSize;
    private int applyBatchSize;

    @Override
    public void onEnable() {
        saveDefaultConfig();
        loadSettings();

        databaseExecutor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(
                    runnable,
                    "WhitelistSync-DB"
            );
            thread.setDaemon(true);
            return thread;
        });

        connectStore();
        startPolling();

        getLogger().info(
                "WhitelistSync enabled; initial sync will run shortly."
        );
    }

    @Override
    public void onDisable() {
        if (pollTask != null) {
            pollTask.cancel();
        }

        if (databaseExecutor != null) {
            databaseExecutor.shutdownNow();
        }

        SyncStore current = store;

        if (current != null) {
            current.close();
        }
    }

    private String loadOrCreateServerId() {
        String configuredId = getConfig()
                .getString("server-id", "")
                .trim();

        if (!configuredId.isEmpty()) {
            try {
                return UUID.fromString(configuredId).toString();
            } catch (IllegalArgumentException exception) {
                getLogger().warning(
                        "Invalid server-id in config.yml; generating a new ID."
                );
            }
        }

        String generatedId = UUID.randomUUID().toString();

        getConfig().set("server-id", generatedId);
        saveConfig();

        getLogger().info("Generated and saved server ID: " + generatedId);

        return generatedId;
    }

    private void loadSettings() {
        FileConfiguration config = getConfig();

        serverId = loadOrCreateServerId();

        intervalSeconds = Math.max(
                2,
                config.getInt("sync-interval-seconds", 5)
        );

        verbose = config.getBoolean("verbose-logging", true);

        startupMode = config.getString("startup-mode", "merge")
                .trim()
                .toLowerCase(Locale.ROOT);

        dbBatchSize = Math.max(
                100,
                config.getInt("db-batch-size", 1000)
        );

        applyBatchSize = Math.max(
                25,
                config.getInt("apply-batch-size", 200)
        );

        if (!startupMode.equals("merge")) {
            getLogger().warning(
                    "Unknown startup-mode '" + startupMode
                    + "'; using merge."
            );
            startupMode = "merge";
        }
    }

    private StoreSettings storeSettings() {
        Map<String, Object> raw
                = new LinkedHashMap<>(getConfig().getValues(true));

        raw.put(
                StoreSettings.DATA_DIRECTORY,
                getDataFolder().getAbsolutePath()
        );

        return StoreSettings.fromFlat(raw);
    }

    /**
     * Creates the store selected by {@code database-type}. Never throws: on
     * failure the store stays {@code null} and is retried by the next sync
     * cycle.
     */
    private void connectStore() {
        SyncStore newStore = null;

        try {
            newStore = storeRegistry.create(
                    storeSettings(),
                    WhitelistSchema.SCHEMA
            );

            SyncStore oldStore = store;

            store = newStore;
            storeInitialized = false;
            lastError = null;

            if (oldStore != null) {
                oldStore.close();
            }

            getLogger().info("Using the " + newStore.type() + " backend.");
        } catch (Exception exception) {
            SyncStore oldStore = store;

            store = null;
            lastError = exception.getMessage();

            if (oldStore != null) {
                oldStore.close();
            }

            getLogger().log(
                    Level.SEVERE,
                    "Database configuration error: "
                    + exception.getMessage(),
                    exception
            );
        }
    }

    private void startPolling() {
        if (pollTask != null) {
            pollTask.cancel();
        }

        long periodTicks = Math.max(
                40L,
                intervalSeconds * 20L
        );

        pollTask = Bukkit.getScheduler().runTaskTimer(
                this,
                this::beginSync,
                40L,
                periodTicks
        );
    }

    private void beginSync() {
        if (!cycleRunning.compareAndSet(false, true)) {
            return;
        }

        if (store == null) {
            connectStore();

            if (store == null) {
                cycleRunning.set(false);
                return;
            }
        }

        // Capture Bukkit state on the main server thread.
        Set<UUID> localSnapshot = currentWhitelist();

        Map<UUID, String> localUsernames = new HashMap<>();

        for (OfflinePlayer player : Bukkit.getWhitelistedPlayers()) {
            localUsernames.put(
                    player.getUniqueId(),
                    player.getName() == null ? "" : player.getName()
            );
        }

        Set<UUID> baseline = lastAppliedSharedSnapshot == null
                ? null
                : new HashSet<>(lastAppliedSharedSnapshot);

        SyncStore db = store;

        try {
            databaseExecutor.execute(() -> {
                try {
                    if (!storeInitialized) {
                        db.initialize();
                        storeInitialized = true;
                    }

                    // Check connectivity before reconciling.
                    db.ping();

                    if (baseline == null && startupMode.equals("merge")) {
                        seedLocalWhitelist(
                                db,
                                localSnapshot,
                                localUsernames
                        );
                    } else if (baseline != null) {
                        Set<UUID> added = new HashSet<>(localSnapshot);
                        added.removeAll(baseline);

                        Set<UUID> removed = new HashSet<>(baseline);
                        removed.removeAll(localSnapshot);

                        for (UUID uuid : added) {
                            publish(db, uuid, true, "local-change");
                        }

                        for (UUID uuid : removed) {
                            publish(db, uuid, false, "local-change");
                        }
                    }

                    Set<UUID> sharedActive = fetchActiveUuids(db);

                    Bukkit.getScheduler().runTask(this, ()
                            -> applySharedWhitelist(
                                    sharedActive,
                                    () -> {
                                        lastAppliedSharedSnapshot
                                        = new HashSet<>(sharedActive);

                                        lastSuccessfulSync.set(
                                                System.currentTimeMillis()
                                        );

                                        lastError = null;
                                        cycleRunning.set(false);
                                    }
                            )
                    );
                } catch (Exception exception) {
                    // Re-create the schema on the next attempt; harmless if it
                    // exists, and heals a dropped table or a restored database.
                    storeInitialized = false;
                    lastError = exception.getMessage();

                    getLogger().log(
                            Level.WARNING,
                            "Database sync failed; local whitelist was "
                            + "not reconciled. Will retry. Cause: "
                            + exception.getMessage(),
                            exception
                    );

                    cycleRunning.set(false);
                }
            });
        } catch (RejectedExecutionException exception) {
            lastError = "Database executor is shutting down";
            cycleRunning.set(false);
        }
    }

    private void publish(
            SyncStore db,
            UUID uuid,
            boolean active,
            String source
    ) throws StoreException {
        // No field values: only the active flag and bookkeeping change, so an
        // existing username is preserved.
        db.publish(uuid.toString(), Map.of(), active, serverId, source);

        if (verbose) {
            getLogger().info(
                    "Published " + (active ? "ADD " : "REMOVE ")
                    + uuid + " to shared whitelist."
            );
        }
    }

    private Set<UUID> fetchActiveUuids(SyncStore db) throws StoreException {
        Set<UUID> active = new HashSet<>();

        for (SyncEntry entry : db.fetchActive(dbBatchSize)) {
            try {
                active.add(UUID.fromString(entry.key()));
            } catch (IllegalArgumentException exception) {
                getLogger().warning(
                        "Ignoring malformed UUID in database: "
                        + entry.key()
                );
            }
        }

        return active;
    }


    private Set<UUID> currentWhitelist() {
        Set<UUID> result = new HashSet<>();

        for (OfflinePlayer player : Bukkit.getWhitelistedPlayers()) {
            result.add(player.getUniqueId());
        }

        return result;
    }


    private void applySharedWhitelist(
            Set<UUID> shared,
            Runnable onSuccess
    ) {
        Set<UUID> local = currentWhitelist();

        List<UUID> toAdd = new ArrayList<>();
        List<UUID> toRemove = new ArrayList<>();

        for (UUID uuid : shared) {
            if (!local.contains(uuid)) {
                toAdd.add(uuid);
            }
        }

        for (UUID uuid : local) {
            if (!shared.contains(uuid)) {
                toRemove.add(uuid);
            }
        }

        List<UUID> operations = new ArrayList<>(
                toAdd.size() + toRemove.size()
        );

        operations.addAll(toAdd);
        operations.addAll(toRemove);

        getLogger().info(
                "Whitelist reconciliation queued: add="
                + toAdd.size() + ", remove=" + toRemove.size()
        );

        applyBatch(operations, 0, toAdd.size(), onSuccess);
    }

    private void applyBatch(
            List<UUID> operations,
            int offset,
            int addCount,
            Runnable onSuccess
    ) {
        try {
            int end = Math.min(
                    offset + applyBatchSize,
                    operations.size()
            );

            for (int i = offset; i < end; i++) {
                UUID uuid = operations.get(i);
                boolean shouldWhitelist = i < addCount;

                Bukkit.getOfflinePlayer(uuid)
                        .setWhitelisted(shouldWhitelist);
            }

            if (end < operations.size()) {
                Bukkit.getScheduler().runTask(
                        this,
                        () -> applyBatch(
                                operations,
                                end,
                                addCount,
                                onSuccess
                        )
                );
            } else {
                onSuccess.run();
            }
        } catch (Exception exception) {
            lastError = exception.getMessage();
            cycleRunning.set(false);

            getLogger().log(
                    Level.WARNING,
                    "Whitelist batch failed; next sync will retry.",
                    exception
            );
        }
    }

    /**
     * Seeds records that are missing from the shared whitelist.
     *
     * Existing shared records are not overwritten during startup merge.
     */
    private void seedLocalWhitelist(
            SyncStore db,
            Set<UUID> localSnapshot,
            Map<UUID, String> usernames
    ) throws StoreException {
        List<SyncEntry> entries = new ArrayList<>(localSnapshot.size());

        for (UUID uuid : localSnapshot) {
            entries.add(new SyncEntry(
                    uuid.toString(),
                    Map.of(
                            WhitelistSchema.USERNAME,
                            usernames.getOrDefault(uuid, "")
                    )
            ));
        }

        db.seedIfAbsent(entries, dbBatchSize, serverId, "startup-merge");

        getLogger().info(
                "Seeded local whitelist candidates: "
                + localSnapshot.size()
        );
    }


    public String statusText() {
        long last = lastSuccessfulSync.get();

        String age = last == 0L
                ? "never"
                : ((System.currentTimeMillis() - last) / 1000L)
                + "s ago";

        SyncStore current = store;

        return "backend=" + (current == null ? "none" : current.type())
                + ", last-success=" + age
                + ", interval=" + intervalSeconds + "s, "
                + (lastError == null
                        ? "database=ok"
                        : "database/error=" + lastError);
    }

    @Override
    public boolean onCommand(
            CommandSender sender,
            Command command,
            String label,
            String[] args
    ) {
        if (!command.getName().equalsIgnoreCase("whitelistsync")) {
            return false;
        }

        if (!sender.hasPermission("whitelistsync.admin")) {
            sender.sendMessage(
                    "You do not have permission to use this command."
            );
            return true;
        }

        String subcommand = args.length == 0
                ? "status"
                : args[0].toLowerCase(Locale.ROOT);

        switch (subcommand) {
            case "status" ->
                sender.sendMessage(
                        "WhitelistSync: " + statusText()
                );

            case "sync" -> {
                if (cycleRunning.get()) {
                    sender.sendMessage(
                            "WhitelistSync: sync already running."
                    );
                } else {
                    Bukkit.getScheduler().runTask(
                            this,
                            this::beginSync
                    );
                    sender.sendMessage("WhitelistSync: sync queued.");
                }
            }

            case "reload" -> {
                if (cycleRunning.get()) {
                    sender.sendMessage(
                            "WhitelistSync: wait for the current sync "
                            + "to finish before reloading."
                    );
                    return true;
                }

                reloadConfig();
                loadSettings();
                connectStore();
                startPolling();

                sender.sendMessage(
                        "WhitelistSync: configuration reloaded; "
                        + "database configuration valid: "
                        + (store != null)
                );
            }

            default ->
                sender.sendMessage(
                        "Usage: /whitelistsync <sync|status|reload>"
                );
        }

        return true;
    }
}
