// 선착순 발급 부하 테스트 (닫힌 모델): VU들이 요청 ITERATIONS건을 나눠 보내고, 응답을 받으면 다음 요청을 보낸다.
// 직접 실행보다 load-test/run.sh를 쓴다 (이벤트 생성, 워밍업, CPU 기록 포함).
//   k6 run -e MODE=redis -e EVENT_ID=1 load-test/issue-spike.js
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';
import { textSummary } from 'https://jslib.k6.io/k6-summary/0.1.0/index.js';

const BASE_URL = __ENV.BASE_URL || 'http://172.30.1.78:30080';
const MODE = __ENV.MODE || 'redis';                 // redis = A 방식(/issue), db = C 방식(/issue-db)
const EVENT_ID = __ENV.EVENT_ID;
const VUS = parseInt(__ENV.VUS || '200', 10);
const ITERATIONS = parseInt(__ENV.ITERATIONS || '100000', 10);
const DUP_RATE = parseFloat(__ENV.DUP_RATE || '0.05'); // 이미 요청한 사용자가 다시 누르는 비율
const RESULT_DIR = __ENV.RESULT_DIR || 'load-test/results';
const QUIET = __ENV.QUIET === '1';                   // 워밍업: 결과 파일을 남기지 않는다

if (!EVENT_ID) throw new Error('EVENT_ID가 필요합니다');
if (MODE !== 'redis' && MODE !== 'db') throw new Error('MODE는 redis 또는 db');

export const options = {
  scenarios: {
    spike: { executor: 'shared-iterations', vus: VUS, iterations: ITERATIONS, maxDuration: '10m' },
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
  tags: { mode: MODE },
};

// 200(ISSUED)과 409(DUPLICATE/SOLD_OUT)는 정상 응답이다.
// 그래서 http_req_failed에는 503(서버 장애)과 k6 쪽 오류(타임아웃, 연결 실패)만 잡힌다.
http.setResponseCallback(http.expectedStatuses(200, 409));

const counters = {
  ISSUED: new Counter('result_issued'),
  SOLD_OUT: new Counter('result_sold_out'),
  DUPLICATE: new Counter('result_duplicate'),
  NOT_OPEN: new Counter('result_not_open'),
  ERROR: new Counter('result_error'),          // 503: Redis/Kafka 장애로 fail-closed
};
const other = new Counter('result_other');       // 본문이 없거나 예상 밖 (k6 오류, 404 등)

const url = `${BASE_URL}/events/${EVENT_ID}/${MODE === 'db' ? 'issue-db' : 'issue'}`;

export default function () {
  const n = exec.scenario.iterationInTest;    // 0..ITERATIONS-1, 모든 VU에서 겹치지 않는 번호
  const userNo = n > 0 && Math.random() < DUP_RATE ? Math.floor(Math.random() * n) : n;
  const res = http.post(url, null, {
    headers: { 'X-User-Id': `u${userNo}` },
    timeout: '10s',
    tags: { name: 'issue' },                  // URL이 이벤트마다 달라도 한 지표로 묶는다
  });
  let result = null;
  try { result = res.json('result'); } catch (e) { /* 본문 없음 */ }
  (counters[result] || other).add(1);
}

export function handleSummary(data) {
  const out = { stdout: textSummary(data, { indent: ' ', enableColors: true }) };
  if (!QUIET) out[`${RESULT_DIR}/${MODE}-${EVENT_ID}.json`] = JSON.stringify(data, null, 2);
  return out;
}
