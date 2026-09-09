// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::fmt::Debug;

use rand::{Rng, SeedableRng, rngs::StdRng};

use super::budget::{Account, Config, MemoryController, Pool, Reservation, Snapshot};

const ACCOUNTS: [Account; 4] = [
    Account::Keyspace(1),
    Account::Keyspace(2),
    Account::Shared,
    Account::Staging,
];

#[derive(Clone)]
struct ExpectedReservation {
    account: Account,
    bytes: u128,
}

// This model only reads its own reservation list. Controller counters never
// determine whether the next operation should succeed.
fn usage(reservations: &[ExpectedReservation], account: Account) -> u128 {
    reservations
        .iter()
        .filter(|reservation| reservation.account == account)
        .map(|reservation| reservation.bytes)
        .sum()
}

fn committed(reservations: &[ExpectedReservation], config: &Config) -> u128 {
    usage(reservations, Account::Shared)
        + usage(reservations, Account::Staging)
        + (config.guarantee as u128).max(usage(reservations, Account::Keyspace(1)))
        + (config.guarantee as u128).max(usage(reservations, Account::Keyspace(2)))
}

fn admits(reservations: &[ExpectedReservation], config: &Config) -> bool {
    committed(reservations, config) <= config.ordinary as u128
        && usage(reservations, Account::Keyspace(1)) <= config.tenant_limit as u128
        && usage(reservations, Account::Keyspace(2)) <= config.tenant_limit as u128
        && usage(reservations, Account::Staging) <= config.staging_limit as u128
}

fn check_result<T, E: Debug>(
    controller: &MemoryController,
    before: Snapshot,
    result: Result<T, E>,
    expected_success: bool,
    seed: u64,
    step: usize,
) -> Option<T> {
    assert_eq!(
        result.is_ok(),
        expected_success,
        "seed={seed:#x}, step={step}, error={:?}",
        result.as_ref().err()
    );
    if expected_success {
        Some(result.unwrap())
    } else {
        assert!(
            controller.snapshot() == before,
            "failed operation changed state: seed={:#x}, step={}",
            seed,
            step
        );
        None
    }
}

fn check_state(
    controller: &MemoryController,
    expected: &[ExpectedReservation],
    actual: &[Reservation],
    config: &Config,
    seed: u64,
    step: usize,
) {
    let snapshot = controller.snapshot();
    let total: u128 = expected.iter().map(|reservation| reservation.bytes).sum();
    assert_eq!(actual.len(), expected.len(), "seed={seed:#x}, step={step}");
    assert_eq!(
        snapshot.ordinary_used as u128, total,
        "seed={seed:#x}, step={step}"
    );
    assert_eq!(
        snapshot.backing_reserved as u128, total,
        "seed={seed:#x}, step={step}"
    );
    assert_eq!(
        snapshot.ordinary_committed as u128,
        committed(expected, config),
        "seed={seed:#x}, step={step}"
    );
    for account in ACCOUNTS {
        let account_snapshot = snapshot
            .accounts
            .iter()
            .find(|entry| entry.account == account);
        assert_eq!(
            account_snapshot.map_or(0, |entry| entry.ordinary as u128),
            usage(expected, account),
            "seed={seed:#x}, step={step}, account={account:?}"
        );
        assert_eq!(
            account_snapshot.map_or(0, |entry| entry.owners),
            expected
                .iter()
                .filter(|entry| entry.account == account)
                .count(),
            "owner count: seed={seed:#x}, step={step}, account={account:?}"
        );
    }
    for (expected, actual) in expected.iter().zip(actual) {
        assert_eq!(
            actual.account(),
            expected.account,
            "seed={seed:#x}, step={step}"
        );
        assert_eq!(
            actual.bytes() as u128,
            expected.bytes,
            "seed={seed:#x}, step={step}"
        );
        assert_eq!(actual.pool(), Pool::Ordinary);
        assert_eq!(actual.category(), "model");
    }
}

#[test]
fn test_ordinary_reservations_match_independent_guarantee_model() {
    for seed in [0x6261_2026_0909, 0x5eed_6a11_0ca1] {
        let config = Config {
            ordinary: 320,
            control: 16,
            reclaim: 16,
            commit: 32,
            commit_window: 8,
            guarantee: 64,
            tenant_limit: 192,
            staging_limit: 64,
            recovery_ms: 100,
        };
        let controller = MemoryController::new(config.clone()).unwrap();
        let leases = [
            controller
                .context(Account::Keyspace(1), "model")
                .activate()
                .unwrap(),
            controller
                .context(Account::Keyspace(2), "model")
                .activate()
                .unwrap(),
        ];
        let mut expected = Vec::<ExpectedReservation>::new();
        let mut actual = Vec::new();

        // Fill all unprotected capacity, then consume both protected shares.
        // A further byte for either tenant must fail even though its L permits it.
        for (step, (account, bytes)) in [
            (Account::Shared, 192),
            (Account::Keyspace(1), 64),
            (Account::Keyspace(2), 64),
            (Account::Keyspace(1), 1),
        ]
        .iter()
        .copied()
        .enumerate()
        {
            let mut candidate = expected.clone();
            candidate.push(ExpectedReservation {
                account,
                bytes: bytes as u128,
            });
            let allowed = admits(&candidate, &config);
            let before = controller.snapshot();
            let result = controller.context(account, "model").reserve(bytes);
            if let Some(reservation) =
                check_result(&controller, before, result, allowed, seed, step)
            {
                actual.push(reservation);
                expected = candidate;
            }
            check_state(&controller, &expected, &actual, &config, seed, step);
        }

        let mut rng = StdRng::seed_from_u64(seed);
        for step in 4..1028 {
            let operation = if expected.is_empty() {
                0
            } else {
                rng.gen_range(0..6)
            };
            let mut candidate = expected.clone();
            match operation {
                0 => {
                    let account = ACCOUNTS[rng.gen_range(0..ACCOUNTS.len())];
                    let bytes = rng.gen_range(0..=config.ordinary + 1);
                    candidate.push(ExpectedReservation {
                        account,
                        bytes: bytes as u128,
                    });
                    let allowed = admits(&candidate, &config);
                    let before = controller.snapshot();
                    let result = controller.context(account, "model").reserve(bytes);
                    if let Some(reservation) =
                        check_result(&controller, before, result, allowed, seed, step)
                    {
                        actual.push(reservation);
                        expected = candidate;
                    }
                }
                1 => {
                    let index = rng.gen_range(0..expected.len());
                    let bytes = rng.gen_range(0..=config.tenant_limit + 1);
                    candidate[index].bytes += bytes as u128;
                    let allowed = admits(&candidate, &config);
                    let before = controller.snapshot();
                    let result = actual[index].try_grow(bytes);
                    if check_result(&controller, before, result, allowed, seed, step).is_some() {
                        expected = candidate;
                    }
                }
                2 => {
                    let index = rng.gen_range(0..expected.len());
                    let bytes = rng.gen_range(0..=expected[index].bytes as usize);
                    expected[index].bytes -= bytes as u128;
                    actual[index].shrink(bytes);
                }
                3 => {
                    let index = rng.gen_range(0..expected.len());
                    let bytes = rng.gen_range(0..=expected[index].bytes as usize + 1);
                    let allowed = bytes as u128 <= expected[index].bytes;
                    let before = controller.snapshot();
                    let result = actual[index].split(bytes);
                    if let Some(reservation) =
                        check_result(&controller, before, result, allowed, seed, step)
                    {
                        expected[index].bytes -= bytes as u128;
                        expected.push(ExpectedReservation {
                            account: expected[index].account,
                            bytes: bytes as u128,
                        });
                        actual.push(reservation);
                    }
                }
                4 => {
                    let index = rng.gen_range(0..expected.len());
                    let account = ACCOUNTS[rng.gen_range(0..ACCOUNTS.len())];
                    candidate[index].account = account;
                    let allowed = admits(&candidate, &config);
                    let before = controller.snapshot();
                    let result = actual[index].try_reassign(account);
                    if check_result(&controller, before, result, allowed, seed, step).is_some() {
                        expected = candidate;
                    }
                }
                _ => {
                    let index = rng.gen_range(0..expected.len());
                    expected.swap_remove(index);
                    drop(actual.swap_remove(index));
                }
            }
            check_state(&controller, &expected, &actual, &config, seed, step);
        }

        actual.clear();
        expected.clear();
        check_state(&controller, &expected, &actual, &config, seed, 1028);
        drop(leases);
        assert_eq!(controller.snapshot().ordinary_committed, 0);
    }
}
