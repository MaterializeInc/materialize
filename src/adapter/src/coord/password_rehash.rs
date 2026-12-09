// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Rehashing of stored role passwords on login.
//!
//! A stored password hash keeps the iteration count it was created with, so raising
//! `scram_iterations` does not strengthen existing hashes. Rehashing needs the plaintext
//! password, which the server only holds while it verifies a cleartext login. The task that
//! verified the password therefore computes the new hash, and the coordinator stores it with
//! [`Op::RehashRolePassword`]. A SASL login never presents the plaintext, so it never rehashes.

use std::num::NonZeroU32;
use std::sync::Arc;

use mz_adapter_types::dyncfgs::ENABLE_PASSWORD_REHASH_ON_LOGIN;
use mz_auth::hash::{scram256_hash, scram256_parse_opts};
use mz_auth::password::Password;
use mz_ore::secure::SecureString;
use mz_repr::role_id::RoleId;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tracing::{debug, warn};

use crate::AdapterError;
use crate::catalog::Op;
use crate::coord::{Coordinator, Message};

/// The number of rehashes that can be in flight, from computing the hash to storing it.
///
/// One, so that a burst of logins after `scram_iterations` is raised adds at most one hashing
/// thread and queues at most one catalog write on the coordinator.
pub(crate) const MAX_IN_FLIGHT_PASSWORD_REHASHES: usize = 1;

/// A rehash for a password verification task to run once the password has verified.
pub(crate) struct PendingPasswordRehash {
    role_id: RoleId,
    iterations: NonZeroU32,
    permits: Arc<Semaphore>,
    internal_cmd_tx: mpsc::UnboundedSender<Message>,
}

impl PendingPasswordRehash {
    /// Hashes `password` and hands the result to the coordinator, unless
    /// [`MAX_IN_FLIGHT_PASSWORD_REHASHES`] are in flight already.
    ///
    /// `password` must have verified against `verified_hash`.
    pub(crate) fn run(self, password: &Password, verified_hash: SecureString) {
        let Ok(permit) = self.permits.try_acquire_owned() else {
            return;
        };
        match scram256_hash(password, &self.iterations) {
            Ok(new_hash) => {
                let _ =
                    self.internal_cmd_tx
                        .send(Message::RolePasswordRehashed(RolePasswordRehash {
                            role_id: self.role_id,
                            expected_hash: verified_hash,
                            new_hash: new_hash.into(),
                            _permit: permit,
                        }));
            }
            Err(e) => warn!("failed to rehash password for role {}: {e}", self.role_id),
        }
    }
}

/// A password hash computed off the coordinator loop, ready to replace a role's stored hash.
#[derive(Debug)]
pub struct RolePasswordRehash {
    role_id: RoleId,
    /// The stored hash that the password verified against.
    expected_hash: SecureString,
    new_hash: SecureString,
    /// Released once the coordinator has stored or discarded the hash.
    _permit: OwnedSemaphorePermit,
}

/// Reports whether `hash` was computed with fewer than `iterations` iterations.
fn hashed_below(hash: &SecureString, iterations: NonZeroU32) -> bool {
    scram256_parse_opts(hash.unsecure()).is_ok_and(|opts| opts.iterations < iterations)
}

impl Coordinator {
    /// Returns the rehash to run if a cleartext login verifies against `hash`, the stored
    /// password hash of `role_id`.
    pub(crate) fn pending_password_rehash(
        &self,
        role_id: RoleId,
        hash: &SecureString,
    ) -> Option<PendingPasswordRehash> {
        let system_config = self.catalog().system_config();
        if !ENABLE_PASSWORD_REHASH_ON_LOGIN.get(system_config.dyncfgs()) {
            return None;
        }
        // The hash of a system role is derived from configuration on every boot. It is not in
        // the durable catalog, so there is nothing to replace.
        if !role_id.is_user() || self.controller.read_only() {
            return None;
        }
        let iterations = system_config.scram_iterations();
        hashed_below(hash, iterations).then(|| PendingPasswordRehash {
            role_id,
            iterations,
            permits: Arc::clone(&self.password_rehash_permits),
            internal_cmd_tx: self.internal_cmd_tx.clone(),
        })
    }

    /// Stores a rehashed password, unless the role's stored hash changed after the password
    /// verified against it.
    pub(crate) async fn handle_role_password_rehashed(&mut self, rehash: RolePasswordRehash) {
        let RolePasswordRehash {
            role_id,
            expected_hash,
            new_hash,
            _permit,
        } = rehash;
        let op = Op::RehashRolePassword {
            id: role_id,
            expected_hash,
            new_hash,
        };
        match self.catalog_transact(None, vec![op]).await {
            Ok(()) => {}
            Err(AdapterError::RolePasswordHashChanged { .. } | AdapterError::ReadOnly) => {
                debug!("discarding rehashed password for role {role_id}");
            }
            Err(e) => warn!("failed to store rehashed password for role {role_id}: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use mz_auth::hash::scram256_hash;

    use super::*;

    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function on OS `linux`
    fn test_hashed_below() {
        let iterations = |n| NonZeroU32::new(n).expect("non-zero");
        let hash = scram256_hash(&"password".into(), &iterations(20)).expect("hash password");
        let hash = SecureString::from(hash);

        assert!(hashed_below(&hash, iterations(21)));
        assert!(!hashed_below(&hash, iterations(20)));
        assert!(!hashed_below(&hash, iterations(19)));
        assert!(
            !hashed_below(&SecureString::from("not a hash"), iterations(21)),
            "an unparseable hash must not be rehashed"
        );
    }
}
