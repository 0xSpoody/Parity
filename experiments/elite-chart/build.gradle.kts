plugins {
    id("com.android.application") version "9.3.1"
    id("org.jetbrains.kotlin.plugin.compose") version "2.2.21"
}

abstract class ShareParityComponents : DefaultTask() {
    @get:InputDirectory abstract val input: DirectoryProperty
    @get:OutputDirectory abstract val output: DirectoryProperty
    @get:javax.inject.Inject abstract val files: org.gradle.api.file.FileSystemOperations

    @TaskAction fun copy() {
        files.sync {
            from(input)
            include("ChartPlot.kt", "ChartSeries.kt", "ChartValues.kt", "ChartLegend.kt")
            into(output)
        }
    }
}

val shared = tasks.register<ShareParityComponents>("shareParityComponents") {
    input.set(layout.projectDirectory.dir("../../android/src/main/java/dev/parity/mobile"))
    output.set(layout.buildDirectory.dir("generated/parity"))
}

android {
    namespace = "dev.parity.chartelite"
    compileSdk = 37
    defaultConfig {
        applicationId = "dev.parity.chartelite"
        minSdk = 31
        targetSdk = 37
    }
    buildFeatures { compose = true }
    buildTypes { release { signingConfig = signingConfigs.getByName("debug") } }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
}

androidComponents.onVariants { variant ->
    variant.sources.java?.addGeneratedSourceDirectory(shared, ShareParityComponents::output)
}

kotlin {
    compilerOptions { jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17) }
}

val vendor = providers.gradleProperty("parityVendor").getOrElse("../../target/chart-elite/vendor")
dependencies {
    implementation(platform("androidx.compose:compose-bom:2026.06.01"))
    implementation("androidx.activity:activity-compose:1.13.0")
    implementation("androidx.compose.material3:material3:1.4.0")
    implementation(files(
        "$vendor/lightweightcharts-5.2.1.aar",
        "$vendor/webkit-1.14.0.aar",
        "$vendor/gson-2.13.2.jar",
    ))
}
