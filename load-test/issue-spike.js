// 선착순 발급 부하 테스트. 직접 실행보다 load-test/run.sh를 쓴다 (이벤트 생성, 워밍업, CPU 기록 포함).
//
// 두 가지 부하 모델:
// - 닫힌 모델 (기본): VU들이 요청 ITERATIONS건을 나눠 보내고, 응답을 받으면 다음 요청을 보낸다.
//   결과 TPS = 그 동시성에서의 최대 처리량. 가장 약한 곳(DB 락, 호스트 CPU 등)까지 밀어붙인다.
// - 열린 모델 (RATE 지정): 응답과 상관없이 초당 RATE건씩 DURATION 동안 새 요청을 시작한다.
//   실제 선착순 오픈처럼 사용자가 서버 속도를 기다려 주지 않는 상황. 같은 부하에서 지연을 비교한다.
//   서버가 못 따라오면 VU가 쌓이고, MAX_VUS를 넘으면 요청을 시작조차 못 한다(dropped_iterations).
//
//   k6 run -e MODE=redis -e EVENT_ID=1 load-test/issue-spike.js
//   k6 run -e MODE=redis -e EVENT_ID=1 -e RATE=800 load-test/issue-spike.js
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';
import { textSummary } from './lib/k6-summary-0.1.0.js';   // 레포에 포함 (원격 import는 실행마다 다운로드)

const BASE_URL = __ENV.BASE_URL || 'http://172.30.1.78:30080';
const MODE = __ENV.MODE || 'redis';                 // redis = A 방식(/issue), db = C 방식(/issue-db)
const EVENT_ID = __ENV.EVENT_ID;
const VUS = parseInt(__ENV.VUS || '200', 10);
const ITERATIONS = parseInt(__ENV.ITERATIONS || '100000', 10);
const DUP_RATE = parseFloat(__ENV.DUP_RATE || '0.05'); // 이미 요청한 사용자가 다시 누르는 비율
const RATE = __ENV.RATE ? parseInt(__ENV.RATE, 10) : null;   // 열린 모델: 초당 요청 수
const DURATION = __ENV.DURATION || '2m';
const MAX_VUS = parseInt(__ENV.MAX_VUS || '2000', 10);
const RESULT_DIR = __ENV.RESULT_DIR || 'load-test/results';
const QUIET = __ENV.QUIET === '1';                   // 워밍업: 결과 파일을 남기지 않는다

if (!EVENT_ID) throw new Error('EVENT_ID가 필요합니다');
if (MODE !== 'redis' && MODE !== 'db') throw new Error('MODE는 redis 또는 db');

const scenario = RATE
  ? { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: VUS, maxVUs: MAX_VUS }
  : { executor: 'shared-iterations', vus: VUS, iterations: ITERATIONS, maxDuration: '10m' };

export const options = {
  scenarios: { spike: scenario },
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
// 위 결과가 아닌 응답은 상태 코드로 나눈다 (장애 중 원인을 구분하려고)
const statusNetwork = new Counter('status_network');   // 상태 0: 연결 실패, 연결 끊김, k6 타임아웃(10초)
const status5xx = new Counter('status_5xx_other');      // 503 외 5xx: 앱 500, Traefik 502/504 등
const status4xx = new Counter('status_4xx_other');      // 404(EVENT_NOT_FOUND), 400 등
const other = new Counter('result_other');              // 그 밖에 예상하지 못한 응답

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
  const counter = counters[result];
  if (counter) counter.add(1);
  else if (res.status === 0) statusNetwork.add(1);
  else if (res.status >= 500) status5xx.add(1);
  else if (res.status >= 400) status4xx.add(1);
  else other.add(1);
}

export function handleSummary(data) {
  const out = { stdout: textSummary(data, { indent: ' ', enableColors: true }) };
  const name = RATE ? `${MODE}-r${RATE}-${EVENT_ID}` : `${MODE}-${EVENT_ID}`;
  if (!QUIET) out[`${RESULT_DIR}/${name}.json`] = JSON.stringify(data, null, 2);
  return out;
}
