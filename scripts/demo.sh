#!/usr/bin/env bash
# End-to-end demo of the API with curl.
#   ./scripts/demo.sh                 # against http://localhost:8000
#   BASE=http://localhost:3000 ./scripts/demo.sh   # through the nginx frontend
# Needs: curl, python3 (only for pretty-printing JSON).
set -euo pipefail

BASE="${BASE:-http://localhost:8000}"
API="$BASE/api/v1"
SAMPLES="$(cd "$(dirname "$0")/.." && pwd)/samples"
PARSER="${PARSER:-gemini}"

json() { python3 -c "import sys,json; print(json.dumps(json.load(sys.stdin), indent=2, ensure_ascii=False))"; }
field() { python3 -c "import sys,json; d=json.load(sys.stdin); print(eval('d' + sys.argv[1]))" "$1"; }
step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

step "Health and available parsers"
curl -fsS "$BASE/health/ready" | json
curl -fsS "$API/parsers" | python3 -c "
import sys, json
for p in json.load(sys.stdin):
    print(f\"  {p['name']:7s} available={p['available']!s:5s} mode={p['mode']:8s} {p['description']}\")"

step "Upload 4 PDFs with parser=$PARSER (one is not a real PDF, so it is rejected)"
UPLOAD=$(curl -sS -X POST "$API/documents" \
  -H "Idempotency-Key: demo-$(date +%s)" \
  -F "parser=$PARSER" \
  -F "files=@$SAMPLES/01_text_report.pdf" \
  -F "files=@$SAMPLES/03_mixed_text_scan_blank.pdf" \
  -F "files=@$SAMPLES/05_filled_form.pdf" \
  -F "files=@$SAMPLES/09_not_really_a.pdf")
echo "$UPLOAD" | json
BATCH=$(echo "$UPLOAD" | field "['batch_id']")
JOB=$(echo "$UPLOAD" | field "['accepted'][0]['job_id']")

step "Live progress over Server-Sent Events (Ctrl+C to skip)"
timeout 60 curl -sN "$API/batches/$BATCH/events" | grep --line-buffered -E '^event:' || true

step "Batch status"
curl -fsS "$API/batches/$BATCH" | python3 -c "
import sys, json
d = json.load(sys.stdin)
print(f\"  done={d['done']} counts={d['counts']}\")
for j in d['jobs']:
    print(f\"  - {j['filename']}: {j['status']}, {j['pages_done']}/{j['page_count']} pages, summary={j['summary_status']}\")
    for w in j['warnings']: print(f'      warning: {w}')"

step "Summary and page 1 of the first file"
curl -fsS "$API/jobs/$JOB" | python3 -c "
import sys, json
j = json.load(sys.stdin)
print(j['summary'] or j['summary_error'])
p = j['pages'][0]
print(f\"\n--- page {p['page']} [{p['status']}, via {p['method']}] ---\n{p['content'][:600]}\")"

step "Paginated pages (offset=1, limit=2)"
curl -fsS "$API/jobs/$JOB/pages?offset=1&limit=2" | python3 -c "
import sys, json
d = json.load(sys.stdin)
print([ (p['page'], p['status'], p['kind']) for p in d['pages'] ])"

step "Re-process the same file with PyPDF"
curl -fsS -X POST "$API/jobs/$JOB/retry" -H "Content-Type: application/json" -d '{"parser":"pypdf"}' | field "['status']"
sleep 3
curl -fsS "$API/jobs/$JOB?include_pages=false" | field "['status'], d['parser']"

step "Error handling examples"
echo "  password-protected PDF without password:"
curl -sS -X POST "$API/documents" -F parser=pypdf -F "files=@$SAMPLES/06_password_secret.pdf" | json
echo "  same file with the password:"
curl -sS -X POST "$API/documents" -F parser=pypdf -F password=secret -F "files=@$SAMPLES/06_password_secret.pdf" | field "['accepted'][0]['filename'], d['accepted'][0]['page_count']"
echo "  unknown parser:"
curl -sS -X POST "$API/documents" -F parser=tesseract -F "files=@$SAMPLES/01_text_report.pdf" | json
echo "  unknown job:"
curl -sS "$API/jobs/00000000000000000000000000000000" | json

step "Download the result as Markdown"
curl -fsS "$API/jobs/$JOB/download?format=md" | head -20

step "Queue / worker stats"
curl -fsS "$API/stats" | json
