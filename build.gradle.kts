import org.gradle.internal.extensions.stdlib.toDefaultLowerCase
import java.net.URI
import java.security.MessageDigest
import Com_hayden_docker_gradle.DockerContext
import org.gradle.kotlin.dsl.getByName
import org.springframework.boot.gradle.tasks.bundling.BootJar
import java.nio.file.Paths

group = "com.hayden"
version = "0.0.1-SNAPSHOT"

plugins {
    base // gives you `assemble`, `clean`, etc.
    id("com.hayden.docker")
}

// Docker configuration
val registryBase = project.property("registryBase") ?: "localhost:5005"
val enableDocker = project.property("enable-docker")?.toString()?.toBoolean()?.or(false) ?: false
val buildGoServices = project.property("build-go-services")?.toString()?.toBoolean()?.or(false) ?: false

val DOCKER_COMPOSE_BIN = providers.gradleProperty("DOCKER_COMPOSE_BIN").orElse("/Users/hayde/.docker/bin/docker-compose").get()

var dockerImages = arrayOf(
    DockerContext(
        "${registryBase}/go-persister",
        "${project.projectDir}/persister/src/main/docker",
        "goPersister"
    ),
    DockerContext(
        "${registryBase}/go-orchestrator",
        "${project.projectDir}/orchestrator/src/main/docker",
        "goOrchestrator"
    )
)

if (!enableDocker || !buildGoServices)
    dockerImages = emptyArray<DockerContext>()

wrapDocker {
    ctx = dockerImages
}



// Change if your Go code is somewhere else
val workDir = layout.projectDirectory.asFile

// Configure cross-compile target(s) once
val targetOs  = providers.gradleProperty("GOOS").orElse("linux")
val targetArch = providers.gradleProperty("GOARCH").orElse("amd64")


// ---- Configs (override with -PGO_VERSION=1.23.3 etc.) ----
val goVersion = providers.gradleProperty("GO_VERSION").orElse("1.25.4")
val goOs = providers.gradleProperty("GOOS").orElse(
    when (System.getProperty("os.name").lowercase()) {
        in listOf("mac os x", "darwin") -> "darwin"
        in listOf("linux") -> "linux"
        in listOf("windows") -> "windows"
        else -> error("Unsupported OS")
    }
)
val goArch = providers.gradleProperty("GOARCH").orElse(
    when (System.getProperty("os.arch").lowercase()) {
        "x86_64", "amd64" -> "amd64"
        "aarch64", "arm64" -> "arm64"
        else -> error("Unsupported arch")
    }
)
val goSha256 = providers.gradleProperty("GO_SHA256").orNull // optional checksum
val goBaseUrl = providers.gradleProperty("GO_DIST_URL").orElse("https://go.dev/dl")

// ---- Paths ----
val cacheDir = layout.buildDirectory.dir("cache/go").get().asFile
val toolsDir = rootProject.layout.projectDirectory.dir("tools/go").asFile
val archiveExt = if (goOs.get() == "windows") "zip" else "tar.gz"
val archiveName = "go${goVersion.get()}.${goOs.get()}-${goArch.get()}.$archiveExt"
val archiveFile = cacheDir.resolve(archiveName)
val installDir = toolsDir.resolve("${goVersion.get()}/${goOs.get()}-${goArch.get()}")
val goRoot = installDir.resolve("go")
val goBin = if (goOs.get() == "windows") goRoot.resolve("bin/go.exe") else goRoot.resolve("bin/go")
val wire = if (goOs.get() == "windows") projectDir.resolve("bin").resolve("wire.exe") else projectDir.resolve("bin").resolve("wire")

// ---- Helper: checksum ----
fun sha256(file: java.io.File): String {
    val md = MessageDigest.getInstance("SHA-256")
    file.inputStream().use { fis ->
        val buf = ByteArray(1024 * 64)
        while (true) {
            val r = fis.read(buf)
            if (r <= 0) break
            md.update(buf, 0, r)
        }
    }
    return md.digest().joinToString("") { "%02x".format(it) }
}

// ---- Task: download toolchain ----
val downloadGo = tasks.register("downloadGo") {
    outputs.file(archiveFile)
    doLast {
        cacheDir.mkdirs()
        if (!archiveFile.exists()) {
            val url = URI("${goBaseUrl.get()}/$archiveName").toURL()
            logger.lifecycle("Downloading $url -> $archiveFile")
            url.openStream().use { input ->
                archiveFile.outputStream().use { output -> input.copyTo(output) }
            }
        } else {
            logger.lifecycle("Using cached ${archiveFile.name}")
        }
        if (!goSha256.isNullOrBlank()) {
            val actual = sha256(archiveFile)
            check(actual.equals(goSha256, ignoreCase = true)) {
                "SHA256 mismatch for ${archiveFile.name}. Expected ${goSha256}, got $actual"
            }
            logger.lifecycle("SHA256 verified for ${archiveFile.name}")
        }
    }
}

// ---- Task: extract to tools/go/<version>/<os-arch> ----
val extractGo = tasks.register<Copy>("extractGo") {
    dependsOn(downloadGo)
    from(
        if (archiveExt == "zip")
            zipTree(archiveFile)
        else
            tarTree(resources.gzip(archiveFile))
    )
    into(installDir)
    // Up-to-date checks
    inputs.file(archiveFile)
    outputs.dir(installDir)
}

val goAbsolutePath = goRoot.resolve("bin").resolve("go").absolutePath

// ---- Convenience: ensure toolchain ready ----
tasks.register<Exec>("goSetup") {
    dependsOn(extractGo)
    usePinnedGoEnv()
    commandLine(goAbsolutePath, "install", "github.com/google/wire/cmd/wire@latest")
    outputs.dir(goRoot)
    outputs.file(projectDir.resolve("bin").resolve("wire"))
}

// ---- Wire your existing Go tasks to use the pinned toolchain ----
// Example goBuild / goTest using the downloaded Go instead of system Go.

fun Exec.usePinnedGoEnv() {
    // Put pinned GOROOT/bin first
    environment("GOROOT", goRoot.absolutePath)
    environment("GOPATH", projectDir)
    environment("PATH", "${goRoot.resolve("bin").absolutePath}${File.pathSeparator}${System.getenv("PATH")}")
    // Optional per-repo caches
    environment("GOCACHE", rootProject.layout.projectDirectory.dir(".cache/go-build").asFile.absolutePath)
    environment("GOMODCACHE", rootProject.layout.projectDirectory.dir(".cache/go-mod").asFile.absolutePath)
    environment("PERSISTER_CONFIG", layout.projectDirectory.dir("resources").asFile.resolve("persister.toml"))
    environment("ORCHESTRATOR_CONFIG", layout.projectDirectory.dir("resources").asFile.resolve("orchestrator.toml"))
}


fun goInputs(workDir: File): List<File> {
    val f = listOf(
            "go.mod",
            "go.sum",
            "cmd",
            "internal",
            "pkg"
        )
        .map { workDir.resolve(it) }

    return f;

}

fun goBinDir(workDir: File): File {
    return workDir.resolve("bin")
}

fun goBinary(workDir: File): File {
    return workDir.resolve("service")
}

val goBinaries by configurations.creating {
    isCanBeConsumed = false
    isCanBeResolved = false
}

//tasks.register("cleanGo") {
//    delete(layout.buildDirectory)
//    delete(layout.projectDirectory.asFile.resolve("persister").resolve("persister"))
//    delete(layout.projectDirectory.asFile.resolve("orchestrator").resolve("orchestrator"))
//}

listOf("Orchestrator", "Persister")
    .forEach {
        if (enableDocker && buildGoServices) {
            tasks.register<Copy>("copyGo${it}") {
                duplicatesStrategy = DuplicatesStrategy.INCLUDE
                if (it.lowercase() == "orchestrator") {
                    into(layout.projectDirectory.dir("orchestrator/src/main/docker"))

                    // Top-level files
                    from(layout.projectDirectory.file("orchestrator/go.mod"))
                    from(layout.projectDirectory.file("orchestrator/main.go"))

                    // Subdirectories: inject, internal, app
                    from(layout.projectDirectory.dir("orchestrator/inject")) {
                        into("inject")
                    }
                    from(layout.projectDirectory.dir("orchestrator/internal")) {
                        into("internal")
                    }
                    from(layout.projectDirectory.dir("orchestrator/app")) {
                        into("app")
                    }

                    tasks.getByPath("goOrchestratorDockerImage")
                        .dependsOn(project(":runner_code").tasks.getByName("runnerTask"), "copyGoOrchestrator")
                } else {
                    into(layout.projectDirectory.dir("persister/src/main/docker"))

                    from(layout.projectDirectory.dir("persister/config")) {
                        into("config")
                    }

                    // Top-level files
                    from(layout.projectDirectory.file("persister/go.mod"))
                    from(layout.projectDirectory.file("persister/main.go"))
                    tasks.getByPath("goPersisterDockerImage")
                        .dependsOn(project(":runner_code").tasks.getByName("runnerTask"), "copyGoPersister")
                }

            }

        }

        val goInputs = goInputs(layout.projectDirectory.dir(it).asFile)
        val binDir = goBinDir(layout.projectDirectory.dir(it).asFile)
        val binary = goBinary(layout.projectDirectory.dir(it).asFile)


        val goFmtAbsolutePath = goRoot.resolve("bin").resolve("gofmt").absolutePath

        val wd = workDir.resolve(it.lowercase())
        tasks.register<Exec>("goVersion${it}") {
            val p = environment.get("PATH")
            environment("PATH", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/tools/go/1.23.3/darwin-arm64/go/bin:/bin:$p")
            dependsOn("goSetup")
            usePinnedGoEnv()
            commandLine(goAbsolutePath,  "version")
        }

        tasks.register<Exec>("goModDownload${it}") {
            dependsOn("goSetup")
            usePinnedGoEnv()
            workingDir(wd)
            commandLine(goAbsolutePath, "mod",  "download")
            inputs.files(wd.resolve("go.mod"), wd.resolve("go.sum"))
            outputs.dir(wd.resolve("pkg/mod")) // module cache (best effort)
        }

        tasks.register<Exec>("goVet${it}") {
            dependsOn("goSetup")
            usePinnedGoEnv()
            workingDir(wd)
            dependsOn("goModDownload${it}")
            commandLine(goAbsolutePath, "vet ./...")
            inputs.files(goInputs)
        }

        tasks.register<Exec>("goWire${it}") {
            dependsOn("goSetup", "testSetup", "goModDownload${it}")
            usePinnedGoEnv()
            workingDir(wd)
            commandLine(wire, "./...")
        }

        tasks.register<Exec>("goTest${it}") {
            dependsOn("goSetup", "testSetup", "goModDownload${it}", "goWire${it}")
            usePinnedGoEnv()
            workingDir(wd)
            commandLine(goAbsolutePath, "test")
            inputs.files(goInputs)

            finalizedBy("testDestroy")
        }

        val outFile = layout.buildDirectory.file("bin/${it.lowercase()}")

        val goBuildTask = tasks.register<Exec>("goBuild${it}") {
            dependsOn("goSetup")
            usePinnedGoEnv()
            workingDir(wd)
            dependsOn("goModDownload${it}")
            // Static-ish binary, reproducible-ish flags
            // -s -w strips symbols; adjust ldflags as you like
            commandLine(
                goAbsolutePath,
                "get",
                it.lowercase()
            )
            commandLine(
                goAbsolutePath,
                "build",
                "-trimpath",
                "-ldflags=-s -w",
                "-o", outFile.get().asFile.absolutePath
            )

            // Gradle caching/up-to-date
//            inputs.files(goInputs)
//            outputs.file(binary)
        }

        tasks.assemble {
            dependsOn("goBuild${it}")
        }

        val exeExt = if (goOs.get() == "windows") ".exe" else ""

        artifacts {
            add(goBinaries.name, outFile) {
                builtBy(goBuildTask)
                type = if (exeExt.isEmpty()) "bin" else "exe"
                classifier = "${it.lowercase()}-${goOs.get()}-${goArch.get()}"
                // Optional: customize logical name users will see
                name = "service-${it.lowercase()}"
            }
        }

    }

if (enableDocker && buildGoServices) {
    tasks.getByPath("goBuildPersister").finalizedBy("buildDocker")
    tasks.getByPath("goBuildOrchestrator").finalizedBy("buildDocker")

    tasks.register("buildDocker") {
        dependsOn("goBuildPersister", "copyGoPersister", "goPersisterDockerImage",
                    "goBuildOrchestrator", "copyGoOrchestrator", "goOrchestratorDockerImage",)
        doLast {
            delete(fileTree(Paths.get(projectDir.path, "persister/src/main/docker")) {
                include("**/*.mod", "**/*.go", "config")
            })
            delete(fileTree(Paths.get(projectDir.path, "orchestrator/src/main/docker")) {
                include("**/*.mod", "**/*.go", "app", "inject", "internal")
            })

            delete(
                Paths.get(projectDir.path, "orchestrator/src/main/docker/app"),
                Paths.get(projectDir.path, "orchestrator/src/main/docker/inject"),
                Paths.get(projectDir.path, "orchestrator/src/main/docker/internal"),
                Paths.get(projectDir.path, "persister/src/main/docker/config")
            )
        }
    }

} else {
    tasks.register("buildDocker")
}


tasks.register<Exec>("testSetup") {
    val wd = file(layout.projectDirectory).resolve("compose")
    print(wd)
    workingDir(wd)
    commandLine(DOCKER_COMPOSE_BIN, "up", "-d")
}

tasks.register<Exec>("testDestroy") {
    val wd = file(layout.projectDirectory).resolve("compose")
    workingDir(wd)
    commandLine(DOCKER_COMPOSE_BIN, "down")
}

tasks.test {
//    dependsOn("goTestPersister")
}