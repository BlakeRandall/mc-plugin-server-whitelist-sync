plugins {
    // Declared here so the plugin modules can apply it without a version.
    id("com.gradleup.shadow") version "9.0.0" apply false
}

allprojects {
    group = "dev.example.sync"
    version = providers.gradleProperty("releaseVersion")
        .orElse("1.0.0-SNAPSHOT")
        .get()

    repositories {
        mavenCentral()
        maven("https://repo.papermc.io/repository/maven-public/")
    }
}

val javaVersion = providers.gradleProperty("javaVersion")
    .orElse("25")
    .get()
    .toInt()

subprojects {
    apply(plugin = "java")

    extensions.configure<JavaPluginExtension> {
        toolchain.languageVersion.set(JavaLanguageVersion.of(javaVersion))
    }

    tasks.withType<JavaCompile>().configureEach {
        options.encoding = "UTF-8"
        options.release.set(javaVersion)
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
    }
}
