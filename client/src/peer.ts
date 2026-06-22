import {
  firstPeer,
  secondPeer,
  type OnRecvFn,
  type OnSignalFn,
} from "./webrtc";

let host = "";
if (import.meta.env.MODE === "development") {
  host = "localhost:3000";
}

export async function peer(first: boolean, onRecvFn: OnRecvFn, id: string) {
  const ws = new WebSocket(`ws://${host}/ws?id=${id}&first=${first}`);
  await new Promise<void>((resolve) =>
    ws.addEventListener("open", () => resolve(), { once: true }),
  );
  let onSignalFn: OnSignalFn = async (_) => {};
  ws.addEventListener("message", (e) => onSignalFn(String(e.data)));
  const send = await (first ? firstPeer : secondPeer)(
    async (data) => {
      ws.send(data);
    },
    (fn) => (onSignalFn = fn),
    onRecvFn,
    "data",
  );
  ws.close();
  return send;
}

export type { OnRecvFn };
