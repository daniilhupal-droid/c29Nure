// Calls to the system through nginx: token, Idempotency-Key, Problem Details, retries (O1.7, O2.4).
// Run the client outside Compose:  python3 -m http.server 8081 --bind 127.0.0.1 --directory web/client

export const API = localStorage.getItem("api") ?? "http://localhost:8080";

export class Problem extends Error {           // an answer in the format of RFC 9457
    constructor(status, body) {
        super(body?.title ?? `HTTP ${status}`);
        this.status = status;
        this.body = body ?? {};
    }
}

export class ResultUnknown extends Error {     // O2.4: no answer after all attempts of a changing request
    constructor(key) {
        super("Результат невідомий: запит міг виконатися. Повторіть його з тим самим ключем " + key);
        this.key = key;
    }
}

let token = sessionStorage.getItem("token");
export const loggedIn = () => Boolean(token);
export const newKey = () => crypto.randomUUID();
const sleep = (ms) => new Promise((done) => setTimeout(done, ms));

function setToken(value) {
    token = value;
    value ? sessionStorage.setItem("token", value) : sessionStorage.removeItem("token");
}

// Exponential backoff with full jitter: a random pause in [0, min(cap, base * 2^attempt)].
// Retry-After of the server wins. Only safe requests are repeated: GET, or a changing request that
// carries an Idempotency-Key (the server returns the stored answer of a repeat).
const RETRY_STATUS = new Set([429, 502, 503, 504]);
const MAX_ATTEMPTS = 5;

function pause(attempt, reply) {
    const after = Number(reply?.headers.get("retry-after"));
    if (after > 0) return after * 1000;
    return Math.random() * Math.min(5000, 300 * 2 ** attempt);
}

export async function call(method, path, {body, idempotencyKey, headers = {}} = {}) {
    const safe = method === "GET" || Boolean(idempotencyKey);
    for (let attempt = 0; ; attempt++) {
        let reply;
        try {
            reply = await fetch(API + path, {
                method,
                headers: {
                    ...(body !== undefined ? {"Content-Type": "application/json"} : {}),
                    ...(token ? {Authorization: `Bearer ${token}`} : {}),
                    ...(idempotencyKey ? {"Idempotency-Key": idempotencyKey} : {}),
                    ...headers,
                },
                body: body !== undefined ? JSON.stringify(body) : undefined,
            });
        } catch (networkError) {                  // the answer was lost: the request may have run
            if (!safe) throw networkError;
            if (attempt + 1 >= MAX_ATTEMPTS) throw idempotencyKey ? new ResultUnknown(idempotencyKey) : networkError;
            await sleep(pause(attempt));
            continue;
        }

        const type = reply.headers.get("content-type") ?? "";
        const data = type.includes("json") ? await reply.json() : await reply.text();
        if (reply.ok) return {status: reply.status, headers: reply.headers, data};

        const inProgress = reply.status === 409 && data?.type?.endsWith("/request-in-progress");
        if (safe && (RETRY_STATUS.has(reply.status) || inProgress) && attempt + 1 < MAX_ATTEMPTS) {
            await sleep(pause(attempt, reply));
            continue;
        }
        if (reply.status === 401 && token) setToken(null);
        throw new Problem(reply.status, typeof data === "object" ? data : {title: data});
    }
}

// All pages of a list with a cursor (O1.5): follow next_cursor until it is null.
export async function allPages(path, limit = 20) {
    const items = [];
    let cursor = null;
    do {
        const query = `?limit=${limit}` + (cursor ? `&cursor=${encodeURIComponent(cursor)}` : "");
        const {data} = await call("GET", path + query);
        items.push(...data.items);
        cursor = data.next_cursor;
    } while (cursor);
    return items;
}

// O4.5: poll a long operation no more often than its Retry-After says, until a final state.
export async function waitOperation(location, onChange) {
    for (;;) {
        const {data, headers} = await call("GET", location);
        onChange?.(data);
        if (data.status === "succeeded" || data.status === "failed") return data;
        await sleep(Number(headers.get("retry-after") ?? 2) * 1000);
    }
}

export async function login(loginName, password) {
    const {data} = await call("POST", "/v1/auth/login", {body: {login: loginName, password}});
    setToken(data.access_token);
    return (await call("GET", "/v1/me")).data;
}

export async function logout() {
    try {
        await call("POST", "/v1/auth/logout");
    } finally {
        setToken(null);
    }
}
