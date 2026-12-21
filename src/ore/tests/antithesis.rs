// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License in the LICENSE file at the
// root of this repository, or online at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::fs;
use std::process::Command;

use serde_json::Value;

/// Set in the child process, which reports to the SDK.
const CHILD: &str = "MZ_ANTITHESIS_TEST_CHILD";

/// The SDK picks its output when it initializes, so the reports run in a child
/// process that has `ANTITHESIS_SDK_LOCAL_OUTPUT` set from the start.
#[test] // allow(test-attribute)
fn reports_unexpected_exits_and_soft_assertions() {
    if std::env::var_os(CHILD).is_some() {
        mz_ore::antithesis::init();
        mz_ore::antithesis::report_halt(
            "probe.rs:1",
            "fenced out old deployment; rebooting as leader",
        );
        mz_ore::antithesis::report_halt("probe.rs:2", "a halt site nobody reviewed");
        mz_ore::antithesis::report_panic(
            "probe.rs:3",
            "failed to initialize storage_controller: \
             Durable(Fence(Epoch { current_epoch: 6, fence_epoch: 7 }))",
        );
        mz_ore::antithesis::report_panic("probe.rs:4", "txns shard should not be closed");
        mz_ore::soft_panic_or_log!("probe soft assertion");
        return;
    }

    let directory = tempfile::tempdir().expect("create SDK output directory");
    let output = directory.path().join("sdk.jsonl");
    let status = Command::new(std::env::current_exe().expect("current test executable"))
        .args(["--exact", "reports_unexpected_exits_and_soft_assertions"])
        .env(CHILD, "1")
        .env("ANTITHESIS_SDK_LOCAL_OUTPUT", &output)
        .env("MZ_SOFT_ASSERTIONS", "0")
        .status()
        .expect("run child");
    assert!(status.success(), "{status:?}");

    let hits: Vec<(String, Value)> = fs::read_to_string(&output)
        .expect("read SDK output")
        .lines()
        .filter_map(|line| {
            let event: Value = serde_json::from_str(line).expect("parse SDK event");
            let assertion = event.get("antithesis_assert")?;
            (assertion["hit"] == true).then(|| {
                (
                    assertion["message"].as_str().expect("message").to_owned(),
                    assertion["details"].clone(),
                )
            })
        })
        .collect();
    let [
        (halt, halt_details),
        (panic, panic_details),
        (soft, soft_details),
    ] = &hits[..]
    else {
        panic!("expected three failed properties, got {hits:#?}");
    };
    assert_eq!(halt, "Materialize process halted for an unexpected reason");
    assert_eq!(halt_details["message"], "a halt site nobody reviewed");
    assert_eq!(panic, "Materialize process panicked");
    assert_eq!(panic_details["location"], "probe.rs:4");
    assert!(
        soft.starts_with("soft assertion failed at ") && soft.contains("tests/antithesis.rs:"),
        "{soft}"
    );
    assert_eq!(soft_details["value"], "probe soft assertion");
}
