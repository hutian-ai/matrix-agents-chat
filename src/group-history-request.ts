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
    quoted.some((v) => v.endsWith("群")) ||
    (quoted.length > 0 &&
      /◇.*(?:消息|记录|发言|聊天|讨论|对话)/u.test(request));
  if (
    !mentions ||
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
  const generic =
    !quoted.length &&
    /(?:^|昨天|今天|前天|昨晚|刚才|之前|在|看|下|问|查|找|搜|[\s，。])(?:的)?群(?:消息|记录|里|聊|内|中|讨论|发言|对话|历史)|group\s+(?:chat|messages?|history)/iu.test(
      request,
    );
  const dates = request.match(/前天|昨天|昨日|昨晚|今天|今日/gu) ?? [];
  const days = new Set(
    dates.map((date) =>
      date === "前天" ? -2 : date.startsWith("昨") ? -1 : 0,
    ),
  );
  // Never turn an ambiguous relative date into an unrestricted lookup.
  if (days.size > 1) return;
  const [dayOffset] = days;
  return { text, quoted, generic, dayOffset };
}
