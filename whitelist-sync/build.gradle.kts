plugins {
    id("com.gradleup.shadow")
}

val paperApiVersion = providers.gradleProperty("paperApiVersion")
    .orElse("26.1.2.build.74-stable")
    .get()

val paperApiTarget = providers.gradleProperty("paperApiTarget")
    .orElse("26.1")
    .get()

dependencies {
    compileOnly("io.papermc.paper:paper-api:$paperApiVersion")
    implementation(project(":sync-core"))

    testImplementation("org.junit.jupiter:junit-jupiter:5.12.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.processResources {
    inputs.property("version", project.version)
    inputs.property("apiVersion", paperApiTarget)
    filesMatching("plugin.yml") {
        expand(
            "version" to project.version,
            "apiVersion" to paperApiTarget
        )
    }
}

tasks.jar {
    archiveClassifier.set("plain")
}

tasks.shadowJar {
    archiveBaseName.set("WhitelistSync")
    archiveVersion.set(project.version.toString())
    archiveClassifier.set("")
    mergeServiceFiles()
}

tasks.build {
    dependsOn(tasks.shadowJar)
}
