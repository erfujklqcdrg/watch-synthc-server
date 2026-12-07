const express = require('express');
const http = require('http');
const WebSocket = require('ws');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// Простой health check для Render
app.get('/', (req, res) => res.send('ok'));

// Хранилище комнат: { roomId: { sockets: Set, state: { action, time } } }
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
                        state: { action: 'pause', time: 0 } // Начальное состояние
                    });
                }
                const room = rooms.get(roomId);
                room.sockets.add(ws);
                ws.roomId = roomId;

                // Отправляем новому участнику текущее состояние комнаты
                ws.send(JSON.stringify({
                    type: 'sync',
                    action: room.state.action,
                    time: room.state.time
                }));
                console.log(`Клиент вошел в комнату: ${roomId}`);
                return;
            }

            // 2. Синхронизация действий (play, pause, seek)
            if (msg.type === 'sync' && ws.roomId) {
                const room = rooms.get(ws.roomId);
                if (!room) return;

                // Обновляем состояние комнаты
                room.state.action = msg.action;
                room.state.time = msg.time;

                // Пересылаем всем остальным в комнате
                const broadcastMsg = JSON.stringify({
                    type: 'sync',
                    action: msg.action,
                    time: msg.time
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

    // Очистка при отключении
    ws.on('close', () => {
        if (ws.roomId && rooms.has(ws.roomId)) {
            const room = rooms.get(ws.roomId);
            room.sockets.delete(ws);
            if (room.sockets.size === 0) {
                rooms.delete(ws.roomId);
                console.log(`Комната ${ws.roomId} удалена (пуста)`);
            }
        }
        console.log('Клиент отключен');
    });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`Сервер запущен на порту ${PORT}`);
});