// SPDX-License-Identifier: MIT

// Renders fixture.json with the render functions copied out of ChatExporter's index.tsx, writing the
// golden files the Rust port must match byte for byte (clock pinned to 2026-12-20 18:30 UTC).
//
//     TZ=UTC bun tests/golden/generate.ts <path/to/ChatExporter/index.tsx> <empty scratch dir>

import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";

const [indexPath, scratch] = process.argv.slice(2);
if (!indexPath || !scratch) throw new Error("usage: TZ=UTC bun generate.ts <index.tsx> <scratch dir>");
if (process.env.TZ !== "UTC") throw new Error("run with TZ=UTC: the Rust test renders in UTC");
const here = dirname(new URL(import.meta.url).pathname);
const lines = readFileSync(indexPath, "utf8").split("\n");

function range(from: number, to: number, startsWith: string) {
    const first = lines[from - 1].trim();
    if (!first.startsWith(startsWith)) throw new Error(`index.tsx line ${from} is "${first}", expected "${startsWith}..."`);
    return lines.slice(from - 1, to).join("\n");
}

const harness = `
const RealDate = Date;
const FIXED = RealDate.UTC(2026, 11, 20, 18, 30, 0);
globalThis.Date = class extends RealDate {
    constructor(...a: any[]) { if (a.length === 0) super(FIXED); else super(...(a as [any])); }
    static now() { return FIXED; }
} as any;

${range(49, 57, "function sanitizeHtml")}
${range(237, 290, "const GROUPING_TIME_THRESHOLD_MS")}
${range(598, 1265, "function formatMarkdown")}

export async function exportStandard(channel: any, options: any, messages: any[]) {
    let out = "";
    const writer = { write: async (chunk: string) => { out += chunk; } };
    const channelName = channel.name;
    const isDark = options.format !== "HtmlLight";
    let totalMessagesExported = 0;
    let isFirstBatch = true;
    let writeBuffer: any[] = [];
${range(1283, 1322, "const flushDiskBuffer")}
${range(1587, 1595, 'if (options.format === "HtmlDark"')}
    totalMessagesExported = messages.length;
    writeBuffer.push(...messages);
${range(1646, 1654, "if (writeBuffer.length > 0)")}
    return out;
}
`;
mkdirSync(scratch, { recursive: true });
const harnessPath = join(scratch, "harness.ts");
writeFileSync(harnessPath, harness);
const { exportStandard } = await import(harnessPath);

// Keys sorted at every level, the order serde_json (without preserve_order) writes them in.
function sortKeys(v: any): any {
    if (Array.isArray(v)) return v.map(sortKeys);
    if (v && typeof v === "object") return Object.fromEntries(Object.keys(v).sort().map(k => [k, sortKeys(v[k])]));
    return v;
}

const EPOCH = 1420070400000n;
let seq = 0n;
const idAt = (iso: string) => (((BigInt(Date.parse(iso)) - EPOCH) << 22n) + seq++).toString();
const alice = { id: "100", username: "alice", global_name: "Alice", avatar: "abc123" };
const bot = { id: "200", username: "HelperBot", global_name: null, avatar: null, bot: true };
const carol = { id: "300", username: "carol", global_name: 'Carol "C" <3', avatar: "def456" };
const dave = { id: "400", username: "dave", global_name: null, avatar: null };

function msg(iso: string, author: any, content: string, extra: Record<string, any> = {}) {
    return { id: idAt(iso), type: 0, timestamp: iso.replace("Z", "+00:00"), edited_timestamp: null, author, content, attachments: [], embeds: [], ...extra };
}

const m1 = msg("2026-03-05T07:04:09.123Z", alice,
    "Hello **bold** *it* _under_ __line__ ~~gone~~ ||secret|| `inline <b>` <@123> <@!124> <#456> <@&789> <:smile:111> <a:dance:222> https://example.com/a_b?x=1 & \"q\" 'a' <script>alert(1)</script>\n```js\nlet x = 1 < 2;\n```",
    { edited_timestamp: "2026-03-05T08:00:00.000000+00:00" });
const messages = [
    m1,
    msg("2026-03-05T07:07:00.000Z", alice, "files:", {
        attachments: [
            { id: "1", filename: "cat.png", content_type: "image/png", url: "https://cdn.discordapp.com/attachments/1/cat.png", size: 1000 },
            { id: "2", filename: "clip.MP4", url: "https://cdn.discordapp.com/attachments/1/clip.MP4", size: 5000 },
            { id: "3", filename: "voice-message.ogg", content_type: "audio/ogg", url: "https://cdn.discordapp.com/attachments/1/voice.ogg", size: 300 },
            { id: "4", filename: 'notes "v2" & <b>.txt', content_type: "text/plain", url: "https://cdn.discordapp.com/attachments/1/notes.txt", size: 256 },
            { id: "5", filename: "empty.bin", url: "https://cdn.discordapp.com/attachments/1/empty.bin", size: 0 },
            { id: "6", filename: "half.bin", url: "https://cdn.discordapp.com/attachments/1/half.bin", size: 1536 },
        ],
    }),
    msg("2026-03-05T07:11:10.000Z", alice, "new group after 7 minutes"),
    msg("2026-03-05T07:11:30.000Z", bot, "bot says hi", {
        embeds: [
            { type: "rich", title: "Title <b>", url: "https://example.com/article", description: "**bold** desc https://example.com/d", color: 5793266, thumbnail: { url: "https://example.com/t.png" } },
            { type: "image", url: "https://example.com/i.png", thumbnail: { url: "https://images.example/i.png" } },
            { type: "gifv", url: "https://tenor.com/x", video: { url: "https://media.tenor.com/x.mp4" } },
            { type: "rich", description: "plain", color: 0, image: { url: "https://example.com/big.png" } },
            { type: "video", video: { url: "https://example.com/v.mp4", width: 640, height: 360 } },
            { type: "rich", title: "no link", color: 255 },
        ],
        reactions: [
            { emoji: { id: "333", name: "party", animated: true }, count: 3 },
            { emoji: { id: null, name: "🔥" }, count: 12 },
            { emoji: { id: "444", name: "static" }, count: 1 },
        ],
        sticker_items: [{ id: "999", name: "Wave", format_type: 1 }],
    }),
    msg("2026-03-05T07:12:00.000Z", carol, "replying", {
        message_reference: { message_id: m1.id },
        referenced_message: { id: m1.id, author: alice, content: "<:smile:111>" + "x".repeat(127) + "😀 after the cut" },
    }),
    msg("2026-03-05T07:12:30.000Z", carol, "status reply", { message_reference: { message_id: "5" } }),
    msg("2026-03-05T07:13:00.000Z", carol, "", {
        message_reference: { message_id: m1.id },
        referenced_message: { id: m1.id, author: { id: "500", username: "erin" }, content: "" },
        attachments: [{ id: "7", filename: "report.pdf", url: "https://cdn.discordapp.com/attachments/1/report.pdf", size: 2048 }],
    }),
    msg("2026-03-05T23:58:00.000Z", dave, "late"),
    msg("2026-03-06T00:01:00.000Z", dave, 'He said "hi", then left.\nSecond line'),
    msg("2026-03-06T00:01:30.000Z", dave, "same day group", { reactions: [{ emoji: { id: null, name: "👍" }, count: 2 }] }),
].map(sortKeys);

const channel = { id: "1474120402944000000", name: 'général <test> & "chat"' };
writeFileSync(join(here, "fixture.json"), JSON.stringify({ channel, messages }, null, 2) + "\n");
for (const [format, file] of [["HtmlDark", "dark.html"], ["HtmlLight", "light.html"], ["Json", "export.json"], ["Csv", "export.csv"], ["PlainText", "export.txt"]]) {
    writeFileSync(join(here, file), await exportStandard(channel, { format }, messages));
}
console.log(`wrote fixture.json and 5 golden files for ${messages.length} messages`);
