pluginManagement {
    providers.gradleProperty("nanofaasPluginDir").orNull?.let { includeBuild(it) }
}

plugins {
    if (providers.gradleProperty("nanofaasPluginDir").isPresent) {
        id("io.github.nanofaas.build")
    }
}

rootProject.name = "nanofaas-control-plane-rust"
