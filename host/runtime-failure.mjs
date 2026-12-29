export function contextOverflow(error) {
  return (
    typeof error === "string" &&
    (/^(?:model_callback_input_too_long|context_length_exceeded|context_window_exceeded|prompt_too_long)$/.test(
      error,
    ) ||
      /^(?:Error: )?(?:Your input exceeds the context window of this model\b|This model's maximum context length is \d+ tokens\b|prompt is too long: \d+ tokens > \d+)/i.test(
        error,
      ))
  );
}

// Some older Windows launchers decoded the system's GBK diagnostic as UTF-8.
// Match that receipt without showing native stderr or private paths in chat.
const legacyMissingPath = Buffer.from(
  "cfb5cdb3d5d2b2bbb5bdd6b8b6a8b5c4c2b7beb6a1a3",
  "hex",
).toString("utf8");

export function missingLaunchPath(error) {
  if (typeof error !== "string") return false;
  if (
    /^(?:Error: )?(?:spawn(?:Sync)? .+ ENOENT|execve.*no such file or directory)/im.test(
      error,
    )
  )
    return true;
  return (
    /process stopped responding|failed to (?:start|spawn|launch)|cannot (?:start|spawn|launch)/i.test(
      error,
    ) &&
    (error.includes(legacyMissingPath) ||
      /系统找不到指定的(?:路径|文件)|the system cannot find the (?:path|file) specified|no such file or directory|\bENOENT\b/i.test(
        error,
      ))
  );
}
