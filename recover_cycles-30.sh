START_LINE=$(wc -l < telemetry/events.jsonl)

SUCCESS=0
FAILED=0

for i in $(seq 1 30); do
    echo
    echo "========== Recovery cycle $i/30 =========="

    CPU_STATUS=$(curl -sS \
        --max-time 10 \
        -o /dev/null \
        -w "%{http_code}" \
        http://127.0.0.1:8080/users/test-cpu)

    echo "CPU failure response: HTTP $CPU_STATUS"

    if [ "$CPU_STATUS" != "500" ]; then
        echo "Unexpected CPU response. Stopping benchmark."
        FAILED=$((FAILED + 1))
        break
    fi

    RECOVERED=0

    for attempt in $(seq 1 50); do
        HEALTH_STATUS=$(curl -sS \
            --max-time 2 \
            -o /dev/null \
            -w "%{http_code}" \
            http://127.0.0.1:8080/users/health \
            2>/dev/null || true)

        if [ "$HEALTH_STATUS" = "200" ]; then
            RECOVERED=1
            break
        fi

        sleep 0.1
    done

    if [ "$RECOVERED" -eq 1 ]; then
        echo "Recovery: SUCCESS"
        SUCCESS=$((SUCCESS + 1))
    else
        echo "Recovery: FAILED"
        FAILED=$((FAILED + 1))
        break
    fi

    sleep 0.2
done

echo
echo "========== BENCHMARK RESULT =========="
echo "Successful cycles: $SUCCESS"
echo "Failed cycles:     $FAILED"
echo "Expected cycles:   30"

echo "$START_LINE" > /tmp/runtime-recovery-start-line

START_LINE=$(cat /tmp/runtime-recovery-start-line)

tail -n +"$((START_LINE + 1))" telemetry/events.jsonl |
jq -c '
  select(
    .event_type == "service.recovery.started" or
    .event_type == "service.recovery.readiness_check.completed" or
    .event_type == "service.recovery.readiness_check.failed" or
    .event_type == "instance.generation.changed" or
    .event_type == "service.recovery.completed" or
    .event_type == "service.recovery.failed"
  )
'
