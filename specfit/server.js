// SpecFit 서버: 정적 파일 + 3단계 멀티 에이전트 파이프라인 API
// 외부 의존성 없이 Node.js 내장 모듈만 사용합니다. (Node 18+ 필요)
const http = require('http');
const fs = require('fs');
const path = require('path');

// .env 간단 로더 (dotenv 없이)
const envPath = path.join(__dirname, '.env');
if (fs.existsSync(envPath)) {
  for (const line of fs.readFileSync(envPath, 'utf8').split(/\r?\n/)) {
    const m = line.match(/^\s*([A-Z_]+)\s*=\s*(.*)\s*$/);
    if (m && !process.env[m[1]]) process.env[m[1]] = m[2];
  }
}

const PORT = Number(process.env.PORT) || 3000;
const API_KEY = process.env.PICKLE_API_KEY || '';
const BASE_URL = (process.env.PICKLE_BASE_URL || '').replace(/\/$/, '');
const MODEL = process.env.PICKLE_MODEL || 'pickle/anthropic/claude-haiku-5.5';
const PUBLIC_DIR = path.join(__dirname, 'public');
const MAX_BODY = 200 * 1024;

// ---------- LLM 호출 ----------
async function callLLM(systemPrompt, userPrompt) {
  const res = await fetch(`${BASE_URL}/chat/completions`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${API_KEY}`,
    },
    body: JSON.stringify({
      model: MODEL,
      temperature: 0.3,
      response_format: { type: 'json_object' },
      messages: [
        { role: 'system', content: systemPrompt },
        { role: 'user', content: userPrompt },
      ],
    }),
  });
  if (!res.ok) throw new Error(`LLM 오류 ${res.status}: ${await res.text()}`);
  const data = await res.json();
  const text = data.choices?.[0]?.message?.content || '';
  return parseJSON(text);
}

function parseJSON(text) {
  try {
    return JSON.parse(text);
  } catch {
    const m = text.match(/\{[\s\S]*\}/);
    if (m) return JSON.parse(m[0]);
    throw new Error('LLM 응답을 JSON으로 파싱하지 못했습니다.');
  }
}

// ---------- Agent 1: 공고 구조화 ----------
const AGENT1_SYS = `너는 공모전·대외활동 공고를 구조화하는 분석가다. 아래 JSON 스키마로만 응답하라.
{
  "field": "지원 분야 (문자열)",
  "activities": ["주요 활동 내용"],
  "preferred": ["우대 조건"],
  "keywords": ["핵심 키워드"],
  "questions": [{"id": "Q1", "text": "지원서 문항 원문", "type": "자소서|기획서|기타"}],
  "deadline": "마감일 (YYYY-MM-DD 또는 원문, 없으면 빈 문자열)"
}`;

// ---------- Agent 2: 매칭 진단 ----------
const AGENT2_SYS = `너는 역량 매칭 진단 전문가다. 공고 구조(JSON)와 지원자 프로필을 비교해 아래 JSON으로만 응답하라.
{
  "score": 0~100 정수 (적합도),
  "summary": "한 줄 총평",
  "topExperiences": [{"title": "경험명", "reason": "어필 이유"}],
  "gaps": ["부족한 점"],
  "strategies": ["부족한 점을 보완하는 지원 전략"]
}
topExperiences는 최대 2개여야 한다.`;

// ---------- Agent 3: 지원서 초안 ----------
const AGENT3_SYS = `너는 공모전·대외활동 지원서 초안 작성 전문가다. 아래 JSON으로만 응답하라.
{
  "drafts": [
    {"questionId": "Q1", "question": "문항", "type": "자소서|기획서|기타", "markdown": "마크다운 초안"}
  ]
}
작성 원칙:
- 자소서 문항: STAR(Situation, Task, Action, Result) 구조, 두괄식(첫 문장에 결론).
- 기획서 문항: '배경/문제 정의 → 솔루션 제안 → 기대효과' 3단계 뼈대.
- 지원자 프로필에 없는 경험이나 수치는 지어내지 말고 [빈칸: ...] 형태로 표시하라.`;

async function runPipeline(notice, profile) {
  if (!API_KEY || !BASE_URL) {
    return runOfflinePipeline(notice, profile);
  }
  const notices = await callLLM(AGENT1_SYS, `[공고]\n${notice}`);
  const diagnosis = await callLLM(
    AGENT2_SYS,
    `[공고 구조]\n${JSON.stringify(notices)}\n\n[지원자 프로필]\n${profile}`
  );
  const drafts = await callLLM(
    AGENT3_SYS,
    `[공고 구조]\n${JSON.stringify(notices)}\n\n[진단 결과]\n${JSON.stringify(diagnosis)}\n\n[지원자 프로필]\n${profile}`
  );
  return { mode: 'llm', notice: notices, diagnosis, drafts: drafts.drafts || [] };
}

// ---------- 오프라인(규칙 기반) 폴백 ----------
const STOP = new Set(['그리고', '또는', '및', 'the', 'and', '에서', '으로', '하는', '있는', '대한', '위한', '통해', '가능', '우대', '경험', '활동', '작성하시오', '제시하시오', '작성', '제시', '마감', '분야', '모집']);

function tokenize(text) {
  return [...new Set(
    (text.toLowerCase().match(/[가-힣a-z][가-힣a-z0-9+#]*/g) || [])
      .filter((t) => t.length >= 2 && !STOP.has(t) && !/(시오|하시오)$/.test(t))
  )];
}

function splitLines(text) {
  return text.split(/\r?\n/).map((s) => s.trim()).filter(Boolean);
}

function runOfflinePipeline(notice, profile) {
  const noticeLines = splitLines(notice);
  const profileLines = splitLines(profile);

  // Agent 1 (규칙): 문항/우대/마감일 추출
  const questions = [];
  let qn = 0;
  for (const line of noticeLines) {
    if (/^(분야|우대|마감|모집|주최)/.test(line)) continue;
    if (/^[0-9]+\s*[.)]/.test(line) || /\?$/.test(line) || /(문항|질문)/.test(line)) {
      qn += 1;
      const type = /기획|방안|아이디어|계획|솔루션/.test(line) ? '기획서' : /지원동기|경험|성장|자기소개|자소서|역량/.test(line) ? '자소서' : '기타';
      questions.push({ id: `Q${qn}`, text: line.replace(/^[0-9]+\s*[.)]\s*/, ''), type });
    }
  }
  const preferredLine = noticeLines.find((l) => /우대/.test(l)) || '';
  const preferred = preferredLine ? preferredLine.replace(/.*우대[^:：]*[:：]?\s*/, '').split(/[,·/]/).map((s) => s.trim()).filter(Boolean) : [];
  const deadlineMatch = notice.match(/(\d{4}[-./]\d{1,2}[-./]\d{1,2})|(\d{1,2}\s*월\s*\d{1,2}\s*일)/);
  const noticeTokens = tokenize(notice);
  const keywords = noticeTokens.slice(0, 15);
  const fieldLine = noticeLines.find((l) => /분야|주제|모집/.test(l)) || '';

  const notice_json = {
    field: fieldLine.replace(/^.*[:：]\s*/, '') || '',
    activities: noticeLines.filter((l) => /활동|역할|수행|진행/.test(l)).slice(0, 5),
    preferred,
    keywords,
    questions: questions.length ? questions : [{ id: 'Q1', text: '지원 동기 및 관련 경험', type: '자소서' }],
    deadline: deadlineMatch ? deadlineMatch[0] : '',
  };

  // Agent 2 (규칙): 키워드 교집합 기반 적합도
  const profileTokens = tokenize(profile);
  const matched = keywords.filter((k) => profileTokens.some((p) => p.includes(k) || k.includes(p)));
  const missing = keywords.filter((k) => !matched.includes(k));
  const ratio = keywords.length ? matched.length / keywords.length : 0;
  const score = Math.round(Math.min(95, 20 + ratio * 80));

  const scoredExp = profileLines.map((line) => ({
    line,
    hit: tokenize(line).filter((t) => keywords.some((k) => k.includes(t) || t.includes(k))).length,
  })).sort((a, b) => b.hit - a.hit).filter((x) => x.hit > 0);

  const topExperiences = scoredExp.slice(0, 2).map((x) => ({
    title: x.line.slice(0, 40),
    reason: `공고 핵심 키워드 ${x.hit}개와 직접 연결됨`,
  }));
  if (topExperiences.length === 0) {
    topExperiences.push({ title: profileLines[0]?.slice(0, 40) || '(경험 입력 필요)', reason: '공고와 직접 겹치는 키워드가 적어 경험 설명을 보강해야 함' });
  }

  const diagnosis = {
    score,
    summary: `공고 핵심 키워드 ${keywords.length}개 중 ${matched.length}개가 프로필에서 확인됨 (오프라인 규칙 분석)`,
    topExperiences,
    gaps: missing.slice(0, 6).map((k) => `"${k}" 관련 경험/근거 부족`),
    strategies: [
      missing.length ? `부족한 키워드("${missing.slice(0, 3).join(', ')}")를 실제 활동 사례로 보강하세요.` : '핵심 키워드를 잘 커버하고 있으니 수치 성과를 강조하세요.',
      '자소서는 두괄식으로 결론을 먼저, 그 뒤에 STAR 순서로 근거를 제시하세요.',
      'API 키를 설정하면 더 정교한 AI 분석을 받을 수 있습니다.',
    ],
  };

  // Agent 3 (규칙): 문항별 STAR / 기획서 3단계 뼈대
  const top = topExperiences[0]?.title || '[빈칸: 대표 경험]';
  const drafts = notice_json.questions.map((q) => {
    const markdown = q.type === '기획서'
      ? `## 1. 배경 및 문제 정의\n- 현황: [빈칸: 공고 주제와 관련된 현황/데이터]\n- 문제: [빈칸: 핵심 문제 1가지]\n\n## 2. 솔루션 제안\n- 핵심 아이디어: [빈칸: 아이디어 한 줄 요약]\n- 실행 방법: [빈칸: 단계별 실행안]\n- 참고 경험: ${top}\n\n## 3. 기대효과\n- 정량 효과: [빈칸: 수치 목표]\n- 정성 효과: [빈칸]`
      : `**결론**: ${top}을(를) 통해 공고가 요구하는 역량을 실질적으로 키워 왔습니다.\n\n- **S (상황)**: [빈칸: 당시 상황]\n- **T (과제)**: [빈칸: 맡은 역할과 목표]\n- **A (행동)**: [빈칸: 구체적으로 한 일 2~3가지]\n- **R (결과)**: [빈칸: 수치로 표현한 성과]\n\n**마무리**: 이 경험을 바탕으로 ${notice_json.field || '해당 분야'}에서 기여하겠습니다.`;
    return { questionId: q.id, question: q.text, type: q.type, markdown };
  });

  return { mode: 'offline', notice: notice_json, diagnosis, drafts };
}

// ---------- HTTP 서버 ----------
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.svg': 'image/svg+xml',
};

function send(res, status, body, type = 'application/json; charset=utf-8') {
  res.writeHead(status, { 'Content-Type': type });
  if (Buffer.isBuffer(body) || typeof body === 'string') return res.end(body);
  res.end(JSON.stringify(body));
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (c) => {
      size += c.length;
      if (size > MAX_BODY) {
        reject(new Error('요청 본문이 너무 큽니다.'));
        req.destroy();
      } else chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  if (req.method === 'POST' && url.pathname === '/api/analyze') {
    try {
      const { notice = '', profile = '' } = JSON.parse((await readBody(req)) || '{}');
      if (!notice.trim() || !profile.trim()) {
        return send(res, 400, { error: '공고 내용과 내 경험을 모두 입력해 주세요.' });
      }
      const result = await runPipeline(notice, profile);
      return send(res, 200, result);
    } catch (err) {
      console.error(err);
      return send(res, 500, { error: err.message || '분석 중 오류가 발생했습니다.' });
    }
  }

  if (req.method === 'GET' && url.pathname === '/api/status') {
    return send(res, 200, { mode: API_KEY && BASE_URL ? 'llm' : 'offline', model: MODEL });
  }

  if (req.method !== 'GET') return send(res, 405, { error: 'Method Not Allowed' });

  const rel = url.pathname === '/' ? 'index.html' : decodeURIComponent(url.pathname.slice(1));
  const filePath = path.normalize(path.join(PUBLIC_DIR, rel));
  if (!filePath.startsWith(PUBLIC_DIR)) return send(res, 403, { error: 'Forbidden' });
  fs.readFile(filePath, (err, data) => {
    if (err) return send(res, 404, { error: 'Not Found' });
    send(res, 200, data, MIME[path.extname(filePath)] || 'application/octet-stream');
  });
});

server.listen(PORT, () => {
  const mode = API_KEY && BASE_URL ? 'LLM 모드' : '오프라인(규칙 기반) 모드';
  console.log(`SpecFit 실행 중: http://localhost:${PORT}  [${mode}]`);
});
