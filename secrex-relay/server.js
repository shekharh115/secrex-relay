async function handleWakeRequest(ws, token, channelHash, silent) {
  const sendResult = (ok, err) => {
    if (ws.readyState === 1) {
      ws.send(JSON.stringify({ t: "WAKE_RESULT", ok, silent: !!silent, err: err || "" }));
    }
  };

  if (!fcmReady) return sendResult(false, "Push not configured on server");

  const now = Date.now();
  const rateKey = token.slice(-24);
  const last = wakeCooldown.get(rateKey) || 0;
  if (now - last < WAKE_COOLDOWN_MS) {
    return sendResult(false, "Wait a few seconds before nudging again");
  }
  wakeCooldown.set(rateKey, now);

  try {
    await getMessaging().send({
      token,
      notification: {
        title: "Secrex",
        body: "New encrypted activity — tap to open"
      },
      data: { type: "PING", ch: channelHash },
      android: {
        priority: "high",
        ttl: 60000,
        notification: {
          channelId: "secrex_direct_ping",
          priority: "max",
          defaultSound: true,
          defaultVibrateTimings: true
        }
      }
    });
    sendResult(true);
  } catch (err) {
    sendResult(false, "Peer unreachable or token expired");
  }
}