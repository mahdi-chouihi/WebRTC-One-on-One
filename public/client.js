const roomInput = document.getElementById("roomInput");
const joinBtn = document.getElementById("joinBtn");
const leaveBtn = document.getElementById("leaveBtn");
const statusEl = document.getElementById("status");

const localVideo = document.getElementById("localVideo");
const remoteVideo = document.getElementById("remoteVideo");

let ws = null;
let pc = null;
let localStream = null;
let roomId = null;

let isPolite = true;
let makingOffer = false;

function setStatus(text) {
  statusEl.textContent = text;
}

function wsUrl() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  return `${proto}://${location.host}`;
}

async function getMedia() {
  if (localStream) return localStream;

  localStream = await navigator.mediaDevices.getUserMedia({
    video: true,
    audio: true,
  });

  localVideo.srcObject = localStream;
  return localStream;
}

function cleanupPeer() {
  makingOffer = false;

  if (pc) {
    pc.onicecandidate = null;
    pc.ontrack = null;
    pc.onconnectionstatechange = null;
    pc.close();
    pc = null;
  }

  remoteVideo.srcObject = null;
}

function send(msg) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(msg));
  }
}

async function createPeerConnection() {
  cleanupPeer();

  pc = new RTCPeerConnection({
    iceServers: [{ urls: "stun:stun.l.google.com:19302" }],
  });

  const stream = await getMedia();
  stream.getTracks().forEach(track => {
    pc.addTrack(track, stream);
  });

  pc.ontrack = (event) => {
    remoteVideo.srcObject = event.streams[0];
  };

  pc.onicecandidate = (event) => {
    if (event.candidate) {
      send({
        type: "ice-candidate",
        candidate: event.candidate,
      });
    }
  };

  pc.onconnectionstatechange = () => {
    setStatus(`Peer connection: ${pc.connectionState}`);
  };
}

async function joinRoom() {
  roomId = roomInput.value.trim();
  if (!roomId) {
    setStatus("Enter a room ID");
    return;
  }

  joinBtn.disabled = true;
  roomInput.disabled = true;

  await getMedia();

  ws = new WebSocket(wsUrl());

  ws.onopen = () => {
    setStatus("Signaling connected. Joining room...");
    send({ type: "join", roomId });
    leaveBtn.disabled = false;
  };

  ws.onmessage = async (event) => {
    const msg = JSON.parse(event.data);

    if (msg.type === "room-full") {
      setStatus(`Room "${msg.roomId}" is full (max 2).`);
      leaveRoom();
      return;
    }

    if (msg.type === "joined") {
      isPolite = msg.peers > 0;
      setStatus(`Joined room "${msg.roomId}". Waiting for peer...`);
      return;
    }

    if (msg.type === "ready") {
      setStatus("Peer ready. Creating connection...");
      await createPeerConnection();

      // ONLY the first peer (impolite one) creates the offer
      if (!isPolite) {
        makingOffer = true;
        await pc.setLocalDescription(await pc.createOffer());
        send({
          type: "offer",
          sdp: pc.localDescription,
        });
        makingOffer = false;
      }

      return;
    }

    if (msg.type === "peer-left") {
      setStatus("Peer left the room.");
      cleanupPeer();
      return;
    }

    // ---- SIGNALING ----

    if (msg.type === "offer") {
      const offerCollision =
        makingOffer || pc.signalingState !== "stable";

      if (offerCollision && !isPolite) {
        return;
      }

      try {
        await pc.setRemoteDescription(msg.sdp);
        await pc.setLocalDescription(await pc.createAnswer());
        send({
          type: "answer",
          sdp: pc.localDescription,
        });
      } catch (err) {
        console.error(err);
      }
      return;
    }

    if (msg.type === "answer") {
      try {
        await pc.setRemoteDescription(msg.sdp);
      } catch (err) {
        console.error(err);
      }
      return;
    }

    if (msg.type === "ice-candidate") {
      try {
        if (msg.candidate) {
          await pc.addIceCandidate(msg.candidate);
        }
      } catch (err) {
        console.warn("ICE add error:", err);
      }
      return;
    }

    if (msg.type === "error") {
      setStatus(`Server error: ${msg.message}`);
    }
  };

  ws.onclose = () => {
    setStatus("Signaling disconnected.");
  };

  ws.onerror = () => {
    setStatus("WebSocket error.");
  };
}

function leaveRoom() {
  leaveBtn.disabled = true;

  if (ws) {
    ws.close();
    ws = null;
  }

  cleanupPeer();

  roomId = null;
  joinBtn.disabled = false;
  roomInput.disabled = false;
  setStatus("Left room.");
}

joinBtn.addEventListener("click", joinRoom);
leaveBtn.addEventListener("click", leaveRoom);
