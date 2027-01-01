const menuId = "download-with-fetchmark";

async function registerMenu() {
  // Safari can reload a development build without firing onInstalled.
  await browser.contextMenus.removeAll();
  browser.contextMenus.create({
    id: menuId,
    title: "Download with Fetchmark",
    contexts: ["link"]
  }, () => {
    if (browser.runtime.lastError) {
      console.warn("Could not register Fetchmark menu:", browser.runtime.lastError.message);
    }
  });
}

registerMenu().catch(error => console.warn("Could not reset Fetchmark menu:", error));

const appId = "com.adnanoff029.fetchmark";

// Safari delivers the one-time connection details only to the installed extension.
async function submitLink(requestId, url) {
  const port = browser.runtime.connectNative(appId);
  const ready = new Promise(resolve => {
    port.onMessage.addListener(({ name, userInfo }) => {
      if (name === "fetchmark-ready" && userInfo?.requestId === requestId) resolve(userInfo);
    });
    port.onDisconnect.addListener(() => resolve(null));
  });
  const timer = setTimeout(() => port.disconnect(), 15000);
  try {
    const launch = await browser.runtime.sendNativeMessage(appId, { requestId });
    if (!launch?.opened) throw new Error("Could not open Fetchmark");
    const connection = await ready;
    if (!connection) throw new Error("Fetchmark did not respond");
    return await browser.runtime.sendNativeMessage(appId, {
      requestId, url, port: connection.port, token: connection.token
    });
  } finally {
    clearTimeout(timer);
    port.disconnect();
  }
}

browser.contextMenus.onClicked.addListener(async (info) => {
  if (info.menuItemId !== menuId || !info.linkUrl) return;

  let url;
  try {
    url = new URL(info.linkUrl);
  } catch {
    return;
  }

  if (url.protocol !== "https:" && url.protocol !== "http:") return;
  if (!url.hostname || url.username || url.password) return;

  const requestId = Array.from(crypto.getRandomValues(new Uint8Array(16)),
    (byte) => byte.toString(16).padStart(2, "0")).join("");

  try {
    const response = await submitLink(requestId, info.linkUrl);
    if (response?.requestId !== requestId || typeof response.jobId !== "string" || !response.jobId) {
      console.warn("Fetchmark did not confirm the download.");
    } else {
      console.log("Fetchmark queued the download.", response.jobId);
    }
  } catch {
    console.warn("Could not contact Fetchmark.");
  }
});
