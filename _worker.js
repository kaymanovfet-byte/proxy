export default {
  async fetch(request, env) {
    const userID = 'cee4f055-e832-422d-be27-023dabcbd29c';
    const upgradeHeader = request.headers.get('Upgrade');
    if (!upgradeHeader || upgradeHeader !== 'websocket') {
      return new Response('Server is running', { status: 200 });
    }
    return await vlessOverWSHandler(request, userID);
  },
};

async function vlessOverWSHandler(request, userID) {
  const webSocketPair = new WebSocketPair();
  const [client, server] = Object.values(webSocketPair);
  server.accept();

  let remoteSocket = null;
  const reader = server.readable.getReader();

  const log = (info) => { console.log(info); };

  reader.read().then(async ({ value, done }) => {
    if (done) return;
    const vlessBuffer = value;
    const addressBuffer = vlessBuffer.slice(17);
    const addressView = new DataView(addressBuffer);
    const addressType = addressView.getUint8(0); // 1: IPv4, 2: Domain, 3: IPv6

    let address = '';
    let addressEnd = 0;
    if (addressType === 1) {
      address = new Uint8Array(addressBuffer.slice(1, 5)).join('.');
      addressEnd = 5;
    } else if (addressType === 2) {
      const domainLength = addressView.getUint8(1);
      address = new TextDecoder().decode(addressBuffer.slice(2, 2 + domainLength));
      addressEnd = 2 + domainLength;
    }

    const port = addressView.getUint16(addressEnd);
    const tcpSocket = connect({ hostname: address, port: port });
    remoteSocket = tcpSocket;

    const writer = server.writable.getWriter();
    tcpSocket.readable.pipeTo(new WritableStream({
      write(chunk) { writer.write(chunk); }
    }));

    const tcpWriter = tcpSocket.writable.getWriter();
    tcpWriter.write(vlessBuffer.slice(addressEnd + 2 + 17)); // Упрощенный сдвиг
    reader.read().then(function process({ value, done }) {
      if (done) return;
      tcpWriter.write(value);
      return reader.read().then(process);
    });
  });

  return new Response(null, { status: 101, webSocket: client });
}
