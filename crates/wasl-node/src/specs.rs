//! The named launch specs of this host (`wasl.launch_specs.set` / `.get`): what other hosts'
//! agents may ask this node to start (`wasl.node.spawn` names one). Set as a whole (by the
//! file supervisor from `wasl.toml`, or a client of the daemon endpoint) and journaled, so they
//! survive a restart without the file being read again.

use wasit_control::RpcError;
use wasl_proto::diag::{emit, WaslEvent};
use wasl_proto::LaunchSpecs;

use crate::journal::{durable, Rec};
use crate::node::{journal_err, now_ms, Node};

/// Why `specs` cannot be stored (a name nobody could ask for).
fn check(specs: &LaunchSpecs) -> Result<(), RpcError> {
    for name in specs.specs.keys() {
        if name.trim().is_empty() || name.chars().any(char::is_whitespace) {
            return Err(RpcError::invalid_params(format!(
                "a launch spec name must be a non-empty word: {name:?}"
            )));
        }
    }
    Ok(())
}

impl Node {
    /// `wasl.launch_specs.set`: replace every spec; returns what is in force (once durable).
    pub async fn set_launch_specs(&self, specs: LaunchSpecs) -> Result<LaunchSpecs, RpcError> {
        check(&specs)?;
        let ack = {
            let mut st = self.lock();
            st.launch_specs = specs.clone();
            let rev = st.next_rev();
            self.inner
                .journal
                .submit(rev, now_ms(), Rec::LaunchSpecs(Box::new(specs.clone())))
        };
        durable(ack).await.map_err(journal_err)?;
        emit(WaslEvent::LaunchSpecsSet {
            specs: u32::try_from(specs.specs.len()).unwrap_or(u32::MAX),
        });
        Ok(specs)
    }

    /// `wasl.launch_specs.get`.
    pub fn launch_specs(&self) -> LaunchSpecs {
        self.lock().launch_specs.clone()
    }
}
