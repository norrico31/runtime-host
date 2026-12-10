use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::{Path, PathBuf},
    process::Command,
};

use wasmtime::{Engine, component::Component};

use crate::config::{BuildConfig, BuildDriver, RuntimeConfig, WorkloadConfig};

pub struct PreflightedWorkload {
    pub workload_name: String,
    pub artifact_path: PathBuf,
    pub instances: usize,
    pub memory_limit: u64,
    pub component: Component,
}

fn build_output_directory(workload_name: &str) -> PathBuf {
    PathBuf::from(".runtime-host")
        .join("build")
        .join(workload_name)
}

fn build_output_path(workload_name: &str) -> PathBuf {
    build_output_directory(workload_name).join(format!("{workload_name}.wasm"))
}

pub fn build_configured_artifacts(
    config: &RuntimeConfig,
) -> wasmtime::Result<BTreeMap<String, PathBuf>> {
    println!("Starting host-managed workload build pipeline...");

    let mut artifacts = BTreeMap::new();

    for (name, workload) in &config.workloads {
        if !workload.enabled {
            println!("Skipping disabled workload: {name}");
            continue;
        }

        if !workload.repository.is_dir() {
            return Err(wasmtime::Error::msg(format!(
                "Build failed for workload '{}': repository directory does not exist: {}",
                name,
                workload.repository.display()
            )));
        }

        let output_dir = build_output_directory(name);
        fs::create_dir_all(&output_dir).map_err(|err| {
            wasmtime::Error::msg(format!(
                "Unable to create build output directory for workload '{}': {}: {}",
                name,
                output_dir.display(),
                err
            ))
        })?;

        let expected_output = build_output_path(name);

        println!(
            "Preparing workload build: name={} driver={:?} repository={} output={}",
            name,
            workload.build.driver,
            workload.repository.display(),
            expected_output.display()
        );

        let generated_artifact = match workload.build.driver {
            BuildDriver::Cargo => build_cargo_workload(name, workload, &workload.build)?,
            BuildDriver::Command => build_command_workload(name, workload, &workload.build)?,
        };

        if !generated_artifact.is_file() {
            return Err(wasmtime::Error::msg(format!(
                "Build completed for workload '{}', but the WASM artifact does not exist: {}",
                name,
                generated_artifact.display()
            )));
        }

        let metadata = fs::metadata(&generated_artifact).map_err(|err| {
            wasmtime::Error::msg(format!(
                "Unable to inspect generated artifact for workload '{}': {}: {}",
                name,
                generated_artifact.display(),
                err
            ))
        })?;

        if metadata.len() == 0 {
            return Err(wasmtime::Error::msg(format!(
                "Build produced an empty WASM artifact for workload '{}': {}",
                name,
                generated_artifact.display()
            )));
        }

        copy_artifact(name, &generated_artifact, &expected_output)?;

        artifacts.insert(name.clone(), expected_output.clone());

        println!(
            "Build artifact ready: workload={} artifact={} size={} bytes",
            name,
            expected_output.display(),
            metadata.len()
        );
    }

    if artifacts.is_empty() {
        return Err(wasmtime::Error::msg(
            "Build pipeline failed: no enabled workload artifacts were produced",
        ));
    }

    println!(
        "Host-managed workload build pipeline completed: {} artifact(s) produced.",
        artifacts.len()
    );

    Ok(artifacts)
}

fn build_cargo_workload(
    name: &str,
    workload: &WorkloadConfig,
    build: &BuildConfig,
) -> wasmtime::Result<PathBuf> {
    let manifest = build
        .manifest
        .clone()
        .unwrap_or_else(|| workload.repository.join("Cargo.toml"));

    if !manifest.is_file() {
        return Err(wasmtime::Error::msg(format!(
            "Cargo build failed for workload '{}': manifest does not exist: {}",
            name,
            manifest.display()
        )));
    }

    let mut command = Command::new("cargo");

    command
        .arg("build")
        .arg("--manifest-path")
        .arg(&manifest)
        .arg("--message-format=json-render-diagnostics");

    if let Some(target) = &build.target {
        command.arg("--target").arg(target);
    }

    if let Some(profile) = &build.profile {
        command.arg("--profile").arg(profile);
    }

    if let Some(package) = &build.package {
        command.arg("--package").arg(package);
    }

    if !build.features.is_empty() {
        command.arg("--features").arg(build.features.join(","));
    }

    if build.no_default_features {
        command.arg("--no-default-features");
    }

    if build.locked {
        command.arg("--locked");
    }

    command.current_dir(&workload.repository);

    let output = command.output().map_err(|err| {
        wasmtime::Error::msg(format!(
            "Unable to execute Cargo for workload '{}': {}. Ensure Cargo is installed and available in PATH.",
            name, err
        ))
    })?;

    if !output.status.success() {
        return Err(wasmtime::Error::msg(format!(
            "Cargo build failed for workload '{}'.\n\
             Manifest: {}\n\
             Exit status: {}\n\
             stdout:\n{}\n\
             stderr:\n{}",
            name,
            manifest.display(),
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);

    let mut wasm_artifacts = Vec::<PathBuf>::new();
    let mut cdylib_artifacts = Vec::<PathBuf>::new();

    for line in stdout.lines() {
        let Ok(message) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };

        if message["reason"] != "compiler-artifact" {
            continue;
        }

        let is_cdylib = message["target"]["kind"]
            .as_array()
            .is_some_and(|kinds| kinds.iter().any(|kind| kind == "cdylib"));

        let Some(filenames) = message["filenames"].as_array() else {
            continue;
        };

        for filename in filenames {
            let Some(filename) = filename.as_str() else {
                continue;
            };

            let path = PathBuf::from(filename);

            if path
                .extension()
                .is_some_and(|extension| extension == "wasm")
            {
                wasm_artifacts.push(path.clone());

                if is_cdylib {
                    cdylib_artifacts.push(path);
                }
            }
        }
    }

    let candidates = if cdylib_artifacts.is_empty() {
        wasm_artifacts
    } else {
        cdylib_artifacts
    };

    let mut unique_candidates = Vec::new();

    for candidate in candidates {
        if !unique_candidates.contains(&candidate) {
            unique_candidates.push(candidate);
        }
    }

    if unique_candidates.len() != 1 {
        return Err(wasmtime::Error::msg(format!(
            "Cargo build completed for workload '{}', but expected exactly one WASM artifact; found {}. Configure build.package if this is a workspace.",
            name,
            unique_candidates.len()
        )));
    }

    let generated = unique_candidates.remove(0);

    if !generated.is_file() {
        return Err(wasmtime::Error::msg(format!(
            "Cargo reported a WASM artifact that does not exist for workload '{}': {}",
            name,
            generated.display()
        )));
    }

    Ok(generated)
}

fn build_command_workload(
    name: &str,
    workload: &WorkloadConfig,
    build: &BuildConfig,
) -> wasmtime::Result<PathBuf> {
    let executable = build.command.as_deref().ok_or_else(|| {
        wasmtime::Error::msg(format!(
            "Command build for workload '{}' requires a command",
            name
        ))
    })?;

    let output_dir = build_output_directory(name);
    fs::create_dir_all(&output_dir).map_err(|err| {
        wasmtime::Error::msg(format!(
            "Unable to create command build output directory '{}': {}",
            output_dir.display(),
            err
        ))
    })?;

    let expected_output = build_output_path(name);

    let mut command = Command::new(executable);

    command
        .current_dir(&workload.repository)
        .args(&build.args)
        .env("RUNTIME_WORKLOAD_NAME", name)
        .env("RUNTIME_REPOSITORY", &workload.repository)
        .env("RUNTIME_OUTPUT_DIR", &output_dir)
        .env("RUNTIME_ARTIFACT", &expected_output);

    let output = command.output().map_err(|err| {
        wasmtime::Error::msg(format!(
            "Unable to execute build command '{}' for workload '{}': {}",
            executable, name, err
        ))
    })?;

    if !output.status.success() {
        return Err(wasmtime::Error::msg(format!(
            "Build command failed for workload '{}'.\n\
             Command: {}\n\
             Exit status: {}\n\
             stdout:\n{}\n\
             stderr:\n{}",
            name,
            executable,
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )));
    }

    // Preferred output: the exact path supplied through RUNTIME_ARTIFACT.
    if expected_output.is_file() {
        return Ok(expected_output);
    }

    // Otherwise, accept exactly one .wasm file in RUNTIME_OUTPUT_DIR.
    let mut candidates = Vec::new();
    collect_wasm_files(&output_dir, &mut candidates).map_err(|err| {
        wasmtime::Error::msg(format!(
            "Unable to inspect command build output for workload '{}': {}",
            name, err
        ))
    })?;

    if candidates.len() != 1 {
        return Err(wasmtime::Error::msg(format!(
            "Command build for workload '{}' must produce exactly one .wasm file in '{}'; found {}. Use the RUNTIME_ARTIFACT environment variable as the output path.",
            name,
            output_dir.display(),
            candidates.len()
        )));
    }

    Ok(candidates.remove(0))
}

fn collect_wasm_files(directory: &Path, results: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();

        if path.is_dir() {
            collect_wasm_files(&path, results)?;
        } else if path
            .extension()
            .is_some_and(|extension| extension == "wasm")
        {
            results.push(path);
        }
    }

    Ok(())
}

fn copy_artifact(workload_name: &str, source: &Path, destination: &Path) -> wasmtime::Result<()> {
    let same_file = source
        .canonicalize()
        .ok()
        .zip(destination.canonicalize().ok())
        .is_some_and(|(source, destination)| source == destination);

    if !same_file {
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                wasmtime::Error::msg(format!(
                    "Unable to create artifact destination directory '{}': {}",
                    parent.display(),
                    err
                ))
            })?;
        }

        fs::copy(source, destination).map_err(|err| {
            wasmtime::Error::msg(format!(
                "Unable to copy artifact for workload '{}' from '{}' to '{}': {}",
                workload_name,
                source.display(),
                destination.display(),
                err
            ))
        })?;
    }

    Ok(())
}

pub fn preflight_components(
    engine: &Engine,
    config: &RuntimeConfig,
    artifacts: &BTreeMap<String, PathBuf>,
) -> wasmtime::Result<Vec<PreflightedWorkload>> {
    println!("Starting workload artifact preflight...");

    let mut preflighted = Vec::new();

    for (name, workload) in &config.workloads {
        if !workload.enabled {
            println!("Skipping disabled workload: {name}");
            continue;
        }

        let path = artifacts.get(name).ok_or_else(|| {
            wasmtime::Error::msg(format!(
                "Artifact preflight failed: no build artifact was registered for workload '{}'",
                name
            ))
        })?;

        println!(
            "Checking WASM component: workload={} path={}",
            name,
            path.display()
        );

        let metadata = fs::metadata(path).map_err(|err| {
            wasmtime::Error::msg(format!(
                "Artifact preflight failed for workload '{}': cannot access '{}': {}",
                name,
                path.display(),
                err
            ))
        })?;

        if !metadata.is_file() || metadata.len() == 0 {
            return Err(wasmtime::Error::msg(format!(
                "Artifact preflight failed for workload '{}': artifact is not a non-empty regular file: {}",
                name,
                path.display()
            )));
        }

        File::open(path).map_err(|err| {
            wasmtime::Error::msg(format!(
                "Artifact preflight failed for workload '{}': cannot read '{}': {}",
                name,
                path.display(),
                err
            ))
        })?;

        let component = Component::from_file(engine, path).map_err(|err| {
            wasmtime::Error::msg(format!(
                "Artifact preflight failed for workload '{}': invalid or unsupported WASM component '{}': {}",
                name,
                path.display(),
                err
            ))
        })?;

        println!(
            "Artifact preflight passed: workload={} size={} bytes",
            name,
            metadata.len()
        );

        preflighted.push(PreflightedWorkload {
            workload_name: name.clone(),
            artifact_path: path.clone(),
            instances: workload.instances,
            memory_limit: workload.resources.memory_limit,
            component,
        });
    }

    if preflighted.is_empty() {
        return Err(wasmtime::Error::msg(
            "Artifact preflight failed: no enabled workloads available",
        ));
    }

    println!(
        "Workload artifact preflight completed: {} workload(s) validated",
        preflighted.len()
    );

    Ok(preflighted)
}
