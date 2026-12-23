pub fn write_extensions(directory: &std::path::Path) {
    std::fs::write(
        directory.join("extensions.json"),
        serde_json::json!({"extensions": extensions()}).to_string(),
    )
    .unwrap();
}

pub fn extensions() -> serde_json::Value {
    serde_json::json!({"agy": {"backend": {
        "kind": "process",
        "process": {
            "command": env!("CARGO_BIN_EXE_minicore-ext-agy"),
            "args": ["serve"],
            "shutdown_timeout_ms": 10_000
        },
        "grants": {"driver": true, "driver_approval": true},
        "required": {"driver": true}
    }}})
}
