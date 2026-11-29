import org.gradle.api.tasks.*
import org.gradle.process.ExecOperations
import javax.inject.Inject
import java.io.ByteArrayOutputStream

plugins {
    id("com.android.application") version "9.3.1"
    id("org.jetbrains.kotlin.plugin.compose") version "2.2.21"
}

abstract class GenerateWire @Inject constructor(private val exec: ExecOperations) : DefaultTask() {
    @get:InputFile abstract val schema: RegularFileProperty
    @get:InputFile abstract val executable: RegularFileProperty
    @get:OutputDirectory abstract val generated: DirectoryProperty

    @TaskAction fun generate() {
        val compiler = executable.get().asFile.absolutePath
        val version = ByteArrayOutputStream()
        exec.exec { commandLine(compiler, "--version"); standardOutput = version }
        check(version.toString().trim() == "libprotoc 33.5") { "Use protoc 33.5 for protobuf-javalite 4.33.5" }
        val proto = schema.get().asFile
        val target = generated.get().asFile.apply { mkdirs() }
        exec.exec { commandLine(compiler, "-I${proto.parent}", "--java_out=lite:${target.absolutePath}", proto.absolutePath) }
    }
}

val wire by tasks.registering(GenerateWire::class) {
    schema.set(layout.projectDirectory.file("../protocol/gateway/v1.proto"))
    executable.set(layout.file(providers.gradleProperty("parityProtoc").map { file(it) }))
    generated.set(layout.buildDirectory.dir("generated/gateway/java"))
}
abstract class FixtureAssets : DefaultTask() {
    @get:Optional @get:InputFile abstract val certificate: RegularFileProperty
    @get:OutputDirectory abstract val generated: DirectoryProperty

    @TaskAction fun copyCertificate() {
        val folder = generated.get().asFile.apply { mkdirs() }
        val target = folder.resolve("fixture_ca.pem")
        val source = certificate.orNull?.asFile
        if (source != null) source.copyTo(target, overwrite = true) else target.delete()
    }
}
val fixtureAssets by tasks.registering(FixtureAssets::class) {
    certificate.set(layout.file(providers.gradleProperty("parityFixtureCa").map { file(it) }))
    generated.set(layout.buildDirectory.dir("generated/fixture-assets"))
}

val identityEndpoint = providers.gradleProperty("parityIdentityEndpoint").orElse("").get()
val identityGoogleAudience = providers.gradleProperty("parityGoogleAudience").orElse("").get()
check(identityEndpoint.isEmpty() || identityEndpoint.matches(Regex("https://localhost:[0-9]{1,5}")))
check(identityGoogleAudience.isEmpty() || identityGoogleAudience.matches(Regex("[A-Za-z0-9.-]+\\.apps\\.googleusercontent\\.com")))
check(identityEndpoint.isEmpty() || providers.gradleProperty("parityFixtureCa").isPresent) {
    "Set parityFixtureCa to the configured localhost identity server certificate"
}

android {
    namespace = "dev.parity.mobile"
    compileSdk = 37
    defaultConfig {
        applicationId = if (identityEndpoint.isEmpty()) "dev.parity.mobile.fixture" else "dev.parity.mobile.identity"
        minSdk = 29
        targetSdk = 37
        versionCode = 1
        versionName = "0.1-fixture"
        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
        buildConfigField("String", "IDENTITY_ENDPOINT", "\"$identityEndpoint\"")
        buildConfigField("String", "IDENTITY_GOOGLE_AUDIENCE", "\"$identityGoogleAudience\"")
    }
    buildTypes {
        debug { applicationIdSuffix = ".debug" }
        release {
            // The fixture's release timing build uses local developer signing.
            signingConfig = signingConfigs.getByName("debug")
            isMinifyEnabled = false
        }
    }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    buildFeatures { compose = true; buildConfig = true }
}
androidComponents.onVariants { variant ->
    variant.sources.java?.addGeneratedSourceDirectory(wire, GenerateWire::generated)
    variant.sources.assets?.addGeneratedSourceDirectory(fixtureAssets, FixtureAssets::generated)
}
kotlin { compilerOptions { jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17) } }
dependencyLocking { lockAllConfigurations() }

dependencies {
    implementation(platform("androidx.compose:compose-bom:2026.06.01"))
    implementation("androidx.activity:activity-compose:1.13.0")
    implementation("androidx.compose.material3:material3:1.4.0")
    implementation("androidx.lifecycle:lifecycle-runtime-compose:2.9.4")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-android:1.9.0")
    implementation("com.squareup.okhttp3:okhttp:4.12.0")
    implementation("io.coil-kt.coil3:coil-core:3.4.0")
    implementation("io.coil-kt.coil3:coil-network-okhttp:3.4.0")
    implementation("io.coil-kt.coil3:coil-network-cache-control:3.4.0")
    implementation("com.google.protobuf:protobuf-javalite:4.33.5")
    implementation("androidx.credentials:credentials:1.6.0")
    implementation("androidx.credentials:credentials-play-services-auth:1.6.0")
    implementation("com.google.android.libraries.identity.googleid:googleid:1.1.1")
    testImplementation("junit:junit:4.13.2")
    androidTestImplementation("androidx.test.ext:junit:1.3.0")
    androidTestImplementation("androidx.test:runner:1.7.0")
}
