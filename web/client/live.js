// Live notifications (O5.4) with recovery from the feed (O5.3).
//
// Order on every (re)connect: open the WebSocket and BUFFER its messages -> read the feed after the
// last applied position up to the head -> apply the buffer. A message is applied only if its
// position is greater than the last applied one, so duplicates (two gateways, feed + socket) are
// ignored, and a gap in positions makes the client read the feed again.
import {API, call} from "./api.js";

const WS = API.replace(/^http/, "ws") + "/v1/ws";

export class Live {
    constructor(userId, onNotification, onState) {
        this.storeKey = `lastPosition:${userId}`;
        this.last = Number(localStorage.getItem(this.storeKey) ?? 0);
        this.onNotification = onNotification;
        this.onState = onState;
        this.stopped = false;
        this.retry = 0;
    }

    async start() {
        this.stopped = false;
        await this.connect();
    }

    stop() {
        this.stopped = true;
        this.socket?.close(1000);
    }

    async connect() {
        const {data} = await call("POST", "/v1/ws-tickets");
        const socket = new WebSocket(`${WS}?ticket=${encodeURIComponent(data.ticket)}`);
        this.socket = socket;
        this.buffer = [];
        this.syncing = true;

        socket.onmessage = (event) => {
            const message = JSON.parse(event.data);
            if (message.type === "ping") return;   // heartbeat of the gateway
            this.syncing ? this.buffer.push(message) : this.applyLive(message);
        };
        socket.onopen = async () => {
            this.retry = 0;
            this.onState("підключено");
            await this.catchUp();
        };
        socket.onclose = (event) => {
            if (this.stopped) return;
            if (event.code === 1008) {             // logout of this session or a refused ticket
                this.onState("сесію завершено (1008)");
                return;
            }
            const wait = Math.min(10000, 500 * 2 ** this.retry++) * Math.random();
            this.onState(`з'єднання закрито (${event.code}), повтор за ${Math.round(wait)} мс`);
            setTimeout(() => this.connect().catch(() => socket.onclose({code: 1006})), wait);
        };
    }

    async catchUp() {
        this.syncing = true;
        const {data: head} = await call("GET", "/v1/me/notifications/head");
        while (this.last < head.position) {
            const {data} = await call("GET", `/v1/me/notifications?after=${this.last}&limit=50`);
            if (data.items.length === 0) break;
            data.items.forEach((item) => this.apply(item));
        }
        this.buffer.sort((a, b) => a.position - b.position).forEach((item) => this.apply(item));
        this.buffer = [];
        this.syncing = false;
    }

    applyLive(message) {
        if (message.position > this.last + 1) {    // a gap: something was missed, read the feed
            this.buffer.push(message);
            this.catchUp();
            return;
        }
        this.apply(message);
    }

    apply(message) {
        if (message.position <= this.last) return; // duplicate or already applied
        this.last = message.position;
        localStorage.setItem(this.storeKey, String(this.last));
        this.onNotification(message);
    }
}
