// Durations are elapsed minutes. Calendar dates use the sender's zone.
function quantity(value: string) {
  if (value === "半") return 0.5;
  if (/^\d/u.test(value)) return Number(value);
  const digit = (c: string) =>
    "一二三四五六七八九".indexOf(c.replace("两", "二")) + 1;
  const [tens, ones] = value.split("十");
  return ones === undefined
    ? digit(value)
    : (tens ? digit(tens) : 1) * 10 + (ones ? digit(ones) : 0);
}

function rollingWindow(request: string) {
  const ranges = [
    ...request.matchAll(
      /(?:最近|过去|近|(?:the\s+)?(?:past|last)\s+)\s*(\d+(?:\.\d+)?|半|[一两二三四五六七八九]?十[一二三四五六七八九]?|[一两二三四五六七八九])\s*(?:个)?(分钟|小时|刻钟|天|minutes?|hours?|days?)/giu,
    ),
  ];
  if (!ranges.length) return { subject: request, duration: undefined };
  if (ranges.length !== 1) return;
  const [phrase, value, unit] = ranges[0]!;
  const count = quantity(value!);
  const minutes = /^(?:天|day)/iu.test(unit!)
    ? 1440
    : /^(?:小时|hour)/iu.test(unit!)
      ? 60
      : unit === "刻钟"
        ? 15
        : 1;
  const duration = count * minutes * 60_000;
  if (!Number.isSafeInteger(duration) || duration <= 0) return;
  return { subject: request.replace(phrase, " "), duration };
}

// The API can offer the tool only for the same request the host would accept.
// Parse the original human text again at execution. Client arguments never
// select another room or expand who can see it.
export function groupHistoryRequest(message: string) {
  const text = message
    .replace(/^[ \t]*>.*$/gm, "")
    .replace(/\x60{3}[\s\S]*?(?:\x60{3}|$)|\x60[^\x60\n]*\x60/gu, "")
    .trim();
  const quoted = [...text.matchAll(/[「“"]([^」”"\n]+)[」”"]/gu)].map(
    (m) => m[1]!,
  );
  const request = text.replace(/[「“"][^」”"\n]+[」”"]/gu, "◇");
  const group =
    /群(?:消息|记录|里|聊|内|中|的|讨论|发言|对话|历史)|group\s+(?:chat|messages?|history)/iu;
  const mentions =
    group.test(request) ||
    /群[^。！？\n]{0,40}(?:消息|记录|发言|讨论|对话)/u.test(request) ||
    quoted.some((v) => v.endsWith("群")) ||
    (quoted.length > 0 &&
      /◇.*(?:消息|记录|发言|聊天|讨论|对话|\b(?:chat|messages?|history)\b)/iu.test(
        request,
      ));
  if (
    !mentions ||
    /(?:群|◇)\s*(?:和|与|及|或者|、|还有|以及)/u.test(request) ||
    quoted.length > 1 ||
    /(?:怎么|如何|教我|能否|是否|可以吗|需要.{0,8}权限|必须.{0,10}吗|不涉及实际|仅作示例|只想了解)|\b(?:how (?:do|can)|can i|permission|tutorial)\b/iu.test(
      request,
    ) ||
    /(?:勿|不要|不用|(?<!特|区|识|分)别|禁止|无需|不必|不许|不得|不能|不查|不看|不引用|不去查|不准|不需要|不允许|先不|暂不|不想|不希望)|\b(?:don't|don’t|do not|never|without)\b/iu.test(
      request,
    )
  )
    return;
  const range = rollingWindow(request);
  if (!range) return;
  const dates = [
    ...new Set(
      range.subject.match(
        /前天|昨天|昨日|昨晚|今天|今日|今晚|(?:上|本|这)(?:周|星期)[一二三四五六日天]|(?<!\d)(?:\d{4}[ \t]*[年/-][ \t]*)?\d{1,2}[ \t]*[月/-][ \t]*\d{1,2}(?:[ \t]*[日号])?(?!\d)|\byesterday\b|\btoday\b/giu,
      ),
    ),
  ];
  if (dates.length > 1 || (range.duration && dates.length)) return;
  const [date] = dates;
  const remainder = date ? request.replaceAll(date, " ") : range.subject;
  if (date) {
    const tail = request.slice(request.indexOf(date) + date.length);
    if (/^\s*(?:之?[前后]|以[前后]|以来|开始|起|至|到|[~～—])/u.test(tail))
      return;
  }
  const times = [...new Set(remainder.match(/上午|下午|晚上|早上|凌晨/gu))];
  if (date?.endsWith("晚")) times.push("晚上");
  // Leave all unparsed modifiers in the subject. The host accepts a
  // request only after accounting for both the room and the full subject.
  if (times.length > 1 || (!date && times.length)) return;
  const dayOffset = !date
    ? undefined
    : date === "前天"
      ? -2
      : /^(?:昨|yesterday)/iu.test(date)
        ? -1
        : /^(?:今|today)/iu.test(date)
          ? 0
          : undefined;
  // Omit a room name only for an entirely generic request. Additional
  // text can carry an unknown target and must not become a default room.
  const subject = times[0] ? remainder.replaceAll(times[0], " ") : remainder;
  // Resolve the placeholder with the same full predicate used at the
  // host. An unquoted name still requires the live room directory.
  if (quoted.length && !groupHistorySubject(subject, "◇")) return;
  const generic = !quoted.length && groupHistorySubject(subject);
  // A room title may require the live directory to delimit. Reject bare
  // mentions without a history predicate before contacting that directory.
  if (
    !quoted.length &&
    !generic &&
    !historyPredicate(subject, true) &&
    !englishCommand.test(subject.trim())
  )
    return;
  return {
    text,
    subject,
    quoted,
    generic,
    dayOffset,
    date,
    time: times[0],
    duration: range.duration,
  };
}

const englishCommand =
  /^(?:please\s+)?(?:search|find|check|show|read|recap|summarize|summarise)\b(?:\s+the\b)?/iu;

// Parse the predicate and its object separately. The room placeholder is
// supplied only after matching a real room, never by free-form caller input.
// Every date, range and modifier must be consumed before a default is safe.
export function groupHistorySubject(subject: string, room?: string) {
  const text = subject.trim().replace(/[，。？！?!.\s]+$/u, "");
  const at = room ? text.indexOf(room) : text.search(/群|\bgroup\b/iu);
  if (at < 0 || (room && at !== text.lastIndexOf(room))) return false;
  const prefix = text.slice(0, at).trim();
  const tail = text.slice(at + (room?.length ?? 0)).trim();
  // A classifier may be outside the room title. Evaluate *each* real
  // title, so both "X" and "X群" matching the same request stay ambiguous.
  const object = room && !tail.startsWith("群") ? "群" + tail : tail;
  const english = room && !/^group\b/iu.test(tail) ? "group " + tail : tail;
  if (/^group\s+(?:chat|messages?|history)$/iu.test(english))
    return englishCommand.exec(prefix)?.[0] === prefix;
  if (
    !/^群(?:里|聊|内|中)?[\s的]*(?:消息|(?:群聊|聊天)?记录|讨论|发言|对话|历史|聊了什么|说了什么|有什么消息|讨论了什么)$/u.test(
      object,
    )
  )
    return false;
  // Parse a first-person request, polite imperative or question. Repeated
  // monosyllabic verbs have the same object. Unknown nouns, additional
  // addressees and unconsumed time modifiers never become a default room.
  return historyPredicate(prefix, false, object);
}

function historyPredicate(prefix: string, allowName: boolean, object = "") {
  const predicate = prefix
    .replace(/^(?:(?:请|麻烦|帮我)\s*){0,2}(?:我(?:想|要))?/u, "")
    .replace(/(?:一下|在|最近|的|[\s，。])+$/u, "");
  const verb =
    /^(?:查询|搜索|回顾|回看|回忆|总结|整理|核对|确认|([查找搜看翻])\1?)/u.exec(
      predicate,
    );
  return (
    (!predicate && /什么|哪些|谁/u.test(object)) ||
    (!!verb && (allowName || verb[0] === predicate))
  );
}
