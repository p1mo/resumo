#!/usr/bin/env bash
set -uo pipefail

report="${RUNNER_TEMP:-/tmp}/resumo-report"
mkdir -p "$report"

run_step() {
    local name="$1"
    shift
    local started=$SECONDS
    "$@" 2>&1 | tee "$report/output.log"
    local status=${PIPESTATUS[0]}
    local result="✅ passed"
    if [ "$status" -ne 0 ]; then
        result="❌ failed"
    fi
    echo "| $name | $result | $((SECONDS - started)) s |" >>"$report/steps.md"
    local escape=$'\033'
    sed -e "s/$escape\[[0-9;]*m//g" -e 's/\r$//' "$report/output.log" |
        awk -v step="$name" -v report="$report" '
            $1 == "Running" { suite = ($2 == "unittests") ? $3 : $2; gsub(/\\/, "/", suite) }
            $1 == "Doc-tests" { suite = "documentation" }
            /SPEED\|/ {
                split(substr($0, index($0, "SPEED|")), speed, "|")
                printf "| %s | %s | %s | %s |\n", speed[2], speed[3], speed[4], speed[5] >> (report "/speed.md")
            }
            /^test result:/ {
                if ($4 + $6 + $8 > 0)
                    printf "| %s | %s | %d | %d | %d | %s |\n", step, suite, $4, $6, $8, $NF >> (report "/suites.md")
                next
            }
            /^test .* \.\.\. / {
                line = $0
                sub(/^test /, "", line)
                split(line, parts, / \.\.\. /)
                mark = "✅"
                if (parts[2] ~ /^FAILED/) mark = "❌"
                if (parts[2] ~ /^ignored/) mark = "⏭️"
                printf "| %s | `%s` | %s |\n", step, parts[1], mark >> (report "/tests.md")
            }
        '
    return "$status"
}

section() {
    local file="$report/$1"
    if [ -f "$file" ]; then
        printf '\n### %s\n\n%s\n%s\n' "$2" "$3" "$4"
        cat "$file"
    fi
}

summary() {
    {
        echo "## $1"
        echo
        echo "\`$(rustc "+$2" --version)\` · $(uname -sm)"
        section steps.md "Steps" "| Step | Result | Time |" "| --- | --- | --- |"
        section suites.md "Test results" "| Step | Suite | Passed | Failed | Ignored | Time |" "| --- | --- | --- | --- | --- | --- |"
        section speed.md "Download speed (local server)" "| Connections | Size | Time | Speed |" "| --- | --- | --- | --- |"
        if [ -f "$report/tests.md" ]; then
            printf '\n<details><summary>All tests</summary>\n\n| Step | Test | Result |\n| --- | --- | --- |\n'
            cat "$report/tests.md"
            printf '\n</details>\n'
        fi
    } >>"${GITHUB_STEP_SUMMARY:-/dev/stdout}"
}

command="$1"
shift
case "$command" in
step) run_step "$@" ;;
summary) summary "$@" ;;
*) exit 2 ;;
esac
