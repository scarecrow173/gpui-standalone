#!/usr/bin/env bash
# Run the randomized unit tests with seeds that no other run has used.
#
#   random-seed-tests.sh <first seed> <rounds>
#
# Pull requests run these tests with the same few seeds every time. Each round
# here is an ordinary test run with a different `SEED`, so tests keep their own
# iteration and case counts. `SEED_TESTS_LIST=1` prints the tests and exits.
set -euo pipefail

first_seed=${1:?usage: random-seed-tests.sh <first seed> <rounds>}
rounds=${2:?usage: random-seed-tests.sh <first seed> <rounds>}

# Tests use up to 1000 sequential seeds from `SEED`, so rounds don't overlap.
seeds_per_round=1000

# Tests that are expected to fail for some seeds.
excluded=(
    # Asserts that at least one of its 100 seeds times out, which is likely but
    # not certain for any seeds other than the default ones.
    test_block_with_timeout
)

# Print the tests in the given files that draw their schedule or input from a
# seed: `#[gpui::property_test]`, `#[gpui::test]` with `iterations`, seeds or an
# `StdRng`, tests in `proptest!`, and callers of `TestRuntime::many` or readers
# of `SEED`. Finding them in the source means new tests need no registration.
randomized_tests() {
    awk '
        FNR == 1 { attribute = name = signature = block_end = "" }
        /^ *\/\// { next }
        /^ *(proptest::)?proptest! *\{/ {
            match($0, /^ */)
            block_end = substr($0, 1, RLENGTH) "}"
        }
        $0 == block_end { block_end = "" }
        /^ *#\[gpui::property_test/ { attribute = "seeded" }
        /^ *#\[gpui::test/ { attribute = /iterations|seed/ ? "seeded" : "gpui" }
        /^ *#\[test\]/ { attribute = block_end != "" ? "seeded" : "plain" }
        /^ *(pub(\([a-z]+\))? +)?(async +)?fn +[a-z_0-9]+/ {
            name = $0
            sub(/^.*fn +/, "", name)
            sub(/[^a-z_0-9].*$/, "", name)
            is_test = attribute != ""
            if (attribute == "seeded") print name
            signature = attribute == "gpui" ? "open" : ""
            attribute = ""
        }
        signature == "open" && /StdRng/ { print name; signature = "" }
        signature == "open" && /\{ *$/ { signature = "" }
        is_test && /TestRuntime::many\(|env::var\("SEED"\)/ { print name }
    ' "$@" | sort -u
}

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

packages=()
names=()
for manifest in crates/*/Cargo.toml; do
    mapfile -d '' -t sources < <(find "${manifest%/*}/src" -name '*.rs' -print0 2>/dev/null)
    ((${#sources[@]})) || continue
    mapfile -t found < <(randomized_tests "${sources[@]}")
    ((${#found[@]})) || continue
    packages+=(-p "$(sed -n '/^name = /{s/.*"\(.*\)".*/\1/p;q;}' "$manifest")")
    names+=("${found[@]}")
done

if [[ -n "${SEED_TESTS_LIST:-}" ]]; then
    printf '%s\n' "${packages[*]}" "${names[@]}"
    exit
fi

join() { local IFS='|'; echo "$*"; }
filter="test(/(^|::)($(join "${names[@]}"))\$/) - test(/(^|::)($(join "${excluded[@]}"))\$/)"

export SCHEDULER_NONINTERACTIVE=1
# Otherwise proptest saves a failing case next to the test's source, and every
# later round fails by replaying it.
export PROPTEST_DISABLE_FAILURE_PERSISTENCE=1
failed=()
for ((round = 0; round < rounds; round++)); do
    seed=$((first_seed + round * seeds_per_round))
    echo "Round $((round + 1)) of $rounds: SEED=$seed"
    # `proptest!` doesn't read `SEED`. Some tests, such as the profiler's, are
    # behind features.
    SEED=$seed PROPTEST_RNG_SEED=$seed cargo nextest run --locked "${packages[@]}" \
        --all-features --lib --no-fail-fast \
        --status-level fail --final-status-level fail -E "$filter" || failed+=("$seed")
done

if ((${#failed[@]})); then
    echo "Failed with these seeds: ${failed[*]}"
    echo "To reproduce a failure, run the test with SEED and PROPTEST_RNG_SEED set to the round's seed."
    exit 1
fi
