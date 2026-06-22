export type OnSignalFn = (data: string) => Promise<void>;
export type OnRecvFn = (bytes: Uint8Array) => void;

function newPeerConn() {
    return new RTCPeerConnection({
        iceServers: [{ urls: "stun:stun.l.google.com:19302" }],
    });
}

export async function firstPeer(
    sendSignalFn: (data: string) => Promise<void>,
    onSignalFn: (fn: OnSignalFn) => void,
    onRecvFn: OnRecvFn,
    dcLabel: string,
) {
    const pc = newPeerConn();
    const dc = pc.createDataChannel(dcLabel);

    dc.binaryType = "arraybuffer";

    dc.addEventListener("message", (event) => {
        onRecvFn(new Uint8Array(event.data));
    });

    pc.addEventListener("icecandidate", async (event) => {
        if (event.candidate) {
            await sendSignalFn(
                JSON.stringify({
                    type: "candidate",
                    candidate: event.candidate,
                }),
            );
        }
    });

    const iceCandidateQueue: RTCIceCandidateInit[] = [];
    onSignalFn(async (data) => {
        const msg = JSON.parse(data);
        if (msg.type === "answer") {
            await pc.setRemoteDescription(msg.answer);
            while (iceCandidateQueue.length > 0) {
                await pc.addIceCandidate(iceCandidateQueue.shift()!);
            }
        }
        if (msg.type === "candidate") {
            if (pc.remoteDescription) {
                await pc.addIceCandidate(msg.candidate);
            } else {
                iceCandidateQueue.push(msg.candidate);
            }
        }
    });
    await pc.setLocalDescription(await pc.createOffer());

    await sendSignalFn(
        JSON.stringify({
            type: "offer",
            offer: pc.localDescription,
        }),
    );

    await new Promise<void>((resolve) => {
        dc.addEventListener("open", () => resolve(), { once: true });
    });
    return (bytes: Uint8Array) => dc.send(bytes.slice());
}

export async function secondPeer(
    sendSignalFn: (data: string) => Promise<void>,
    onSignalFn: (fn: OnSignalFn) => void,
    onRecvFn: OnRecvFn,
    dcLabel: string,
) {
    const pc = newPeerConn();

    pc.addEventListener("icecandidate", async (event) => {
        if (event.candidate) {
            await sendSignalFn(
                JSON.stringify({
                    type: "candidate",
                    candidate: event.candidate,
                }),
            );
        }
    });
    const iceCandidateQueue: RTCIceCandidateInit[] = [];
    onSignalFn(async (data) => {
        const msg = JSON.parse(data);

        if (msg.type === "offer") {
            await pc.setRemoteDescription(msg.offer);
            while (iceCandidateQueue.length > 0) {
                await pc.addIceCandidate(iceCandidateQueue.shift()!);
            }

            await pc.setLocalDescription(await pc.createAnswer());

            await sendSignalFn(
                JSON.stringify({
                    type: "answer",
                    answer: pc.localDescription,
                }),
            );
        }
        if (msg.type === "candidate") {
            if (pc.remoteDescription) {
                await pc.addIceCandidate(msg.candidate);
            } else {
                iceCandidateQueue.push(msg.candidate);
            }
        }
    });
    while (true) {
        const event = await new Promise<RTCDataChannelEvent>((resolve) => {
            pc.addEventListener("datachannel", (event) => resolve(event), {
                once: true,
            });
        });
        const dc = event.channel;
        if (dc.label !== dcLabel) {
            continue;
        }
        dc.binaryType = "arraybuffer";
        await new Promise<void>((resolve) => {
            if (dc.readyState === "open") {
                resolve();
            } else {
                dc.addEventListener("open", () => resolve(), { once: true });
            }
        });

        dc.addEventListener("message", (event) => {
            onRecvFn(new Uint8Array(event.data));
        });
        return (bytes: Uint8Array) => dc.send(bytes.slice());
    }
}
