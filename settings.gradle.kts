pluginManagement {
    providers.gradleProperty("nanofaasPluginDir")
        .orNull?.let { includeBuild(it) }
}

plugins {
    if (providers.gradleProperty("nanofaasPluginDir").isPresent) {
        id("io.github.nanofaas.build")
    } else if (!providers.gradleProperty("nanofaasPluginVersion").get().endsWith("-SNAPSHOT")) {
        id("io.github.nanofaas.build") version providers.gradleProperty("nanofaasPluginVersion").get()
    }
}

rootProject.name = "nanofaas-control-plane-rust"
