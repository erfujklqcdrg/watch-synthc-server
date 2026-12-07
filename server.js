const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.get('/', (req, res) => res.send('ok'));

// Хранилище комнат: { roomId: { sockets: Set, state: { videoUrl, action, time } } }
const rooms = new Map();

wss.on('connection', (ws) => {
    console.log('Клиент подключен');

    ws.on('message', (data) => {
        try {
            const msg = JSON.parse(data);

            // 1. Вход в комнату
            if (msg.type === 'join') {
                const roomId = msg.roomId;
                if (!rooms.has(roomId)) {
                    rooms.set(roomId, {
                        sockets: new Set(),
                        // Начальное пустое состояние
                        state: { videoUrl: '', action: 'pause', time: 0 } 
                    });
                }
                const room = rooms.get(roomId);
                room.sockets.add(ws);
                ws.roomId = roomId;

                // Отправляем новому участнику текущее состояние комнаты
                // (ссылку и на каком моменте остановились)
                ws.send(JSON.stringify({
                    type: 'sync',
                    videoUrl: room.state.videoUrl,
                    action: room.state.action,
                    time: room.state.time
                }));
                console.log(`Клиент вошел в комнату: ${roomId}`);
                return;
            }

            // 2. Синхронизация действий (play, pause, seek, load)
            if (msg.type === 'sync' && ws.roomId) {
                const room = rooms.get(ws.roomId);
                if (!room) return;

                // Обновляем состояние комнаты на сервере
                if (msg.videoUrl !== undefined) room.state.videoUrl = msg.videoUrl;
                if (msg.action !== undefined) room.state.action = msg.action;
                if (msg.time !== undefined) room.state.time = msg.time;

                // Пересылаем всем остальным в комнате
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
        } catch (e) {
            console.error('Ошибка обработки сообщения:', e);
        }
    });

    ws.on('close', () => {
        if (ws.roomId && rooms.has(ws.roomId)) {
            const room = rooms.get(ws.roomId);
            room.sockets.delete(ws);
            // Не удаляем комнату, даже если все вышли, 
            // чтобы состояние сохранялось для следующего входа
            console.log(`Клиент отключен от комнаты ${ws.roomId}`);
        }
    });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`Сервер запущен на порту ${PORT}`);
});
