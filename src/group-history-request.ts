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
  // A casual mention of a group isn't a request for its history.
  if (
    !/(?:查|回顾|回看|回忆|找|翻|核对|确认|搜|看|总结|整理|复述|讨论了|聊了|说了|提到|发了|发过|讲了|记得|(?:什么|哪些).{0,6}(?:消息|讨论|发言|记录|内容)|(?:群里|群中|群内).{0,8}(?:什么|哪些|谁))|\b(?:search|find|check|show|recap|read|what|who|look up|summari[sz]e)\b/iu.test(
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
  const generic = !quoted.length && groupHistorySubject(subject);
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

// A default time range is safe only for a complete history request. Apply
// the same grammar after removing a verified room name and parsed time.
export function groupHistorySubject(subject: string) {
  return (
    /^(?:帮我|麻烦|请|看|查|询|一下|搜|索|找|翻|回顾|回忆|总结|整理|核对|确认|在|的|最近|[\s，。])*群(?:里|聊|内|中)?[\s的]*(?:消息|聊天记录|记录|讨论|发言|对话|历史|聊了什么|说了什么|有什么消息|讨论了什么)[\s，。？！?!]*$/u.test(
      subject.trim(),
    ) ||
    /^(?:please\s+)?(?:search|find|check|show|read|recap|summarize|summarise)\s+(?:the\s+)?group\s+(?:chat|messages?|history)[\s?.!]*$/iu.test(
      subject.trim(),
    )
  );
}
