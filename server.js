const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.get('/', (req, res) => res.send('ok'));

const rooms = new Map();

wss.on('connection', (ws) => {
    console.log('Клиент подключен');

    ws.on('message', (data) => {
        try {
            const msg = JSON.parse(data);

            if (msg.type === 'join') {
                const roomId = msg.roomId;
                if (!rooms.has(roomId)) {
                    rooms.set(roomId, {
                        sockets: new Set(),
                        state: { videoUrl: '', action: 'pause', time: 0 } 
                    });
                }
                const room = rooms.get(roomId);
                room.sockets.add(ws);
                ws.roomId = roomId;
                ws.clientId = msg.clientId; // Уникальный ID устройства для чата

                // Отправляем новому участнику текущее состояние
                ws.send(JSON.stringify({
                    type: 'sync',
                    videoUrl: room.state.videoUrl,
                    action: room.state.action,
                    time: room.state.time
                }));
                return;
            }

            if (msg.type === 'sync' && ws.roomId) {
                const room = rooms.get(ws.roomId);
                if (!room) return;

                if (msg.videoUrl !== undefined) room.state.videoUrl = msg.videoUrl;
                if (msg.action !== undefined) room.state.action = msg.action;
                if (msg.time !== undefined) room.state.time = msg.time;

                const broadcastMsg = JSON.stringify({
                    type: 'sync',
                    videoUrl: room.state.videoUrl,
                    action: room.state.action,
                    time: room.state.time
                });

                room.sockets.forEach((client) => {
                    if (client !== ws && client.readyState === WebSocket.OPEN) {
                        client.send(broadcastMsg);
                    }
                });
            }

            // Обработка сообщений чата
            if (msg.type === 'chat' && ws.roomId) {
                const room = rooms.get(ws.roomId);
                if (!room) return;

                const chatMsg = JSON.stringify({
                    type: 'chat',
                    sender: ws.clientId,
                    text: msg.text,
                    timestamp: Date.now()
                });

                room.sockets.forEach((client) => {
                    if (client.readyState === WebSocket.OPEN) {
                        client.send(chatMsg);
                    }
                });
            }

        } catch (e) {
            console.error('Ошибка обработки:', e);
        }
    });

    ws.on('close', () => {
        if (ws.roomId && rooms.has(ws.roomId)) {
            const room = rooms.get(ws.roomId);
            room.sockets.delete(ws);
            if (room.sockets.size === 0) {
                rooms.delete(ws.roomId);
            }
        }
    });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`Сервер запущен на порту ${PORT}`);
});
