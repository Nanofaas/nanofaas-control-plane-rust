pluginManagement {
    providers.gradleProperty("nanofaasPluginDir")
        .orNull?.let { includeBuild(it) } ?: run {
            if (file("../nanofaas-gradle-plugin/settings.gradle").isFile) includeBuild("../nanofaas-gradle-plugin")
        }
}

plugins {
    if (providers.gradleProperty("nanofaasPluginDir").isPresent) {
        id("io.github.nanofaas.build")
    } else if (!providers.gradleProperty("nanofaasPluginVersion").get().endsWith("-SNAPSHOT")) {
        id("io.github.nanofaas.build") version providers.gradleProperty("nanofaasPluginVersion").get()
    }
}

rootProject.name = "nanofaas-control-plane-rust"
