import json
import random
import socket
import threading
import time
import sys

import pygame

# Морской бой LAN — Python 3.10+ / Pygame
# Один игрок нажимает «Создать игру», второй — «Подключиться».
# Сервер пересылает сообщения между двумя игроками; игровая логика выполняется на клиентах.

WIDTH, HEIGHT = 1000, 720
FPS = 60
PORT = 50555
CELL = 34
BOARD_X = 70
BOARD_Y = 185
RIGHT_X = 560

BG = (8, 22, 42)
PANEL = (15, 39, 67)
PANEL2 = (20, 54, 87)
WHITE = (235, 244, 250)
MUTED = (155, 181, 202)
BLUE = (40, 125, 185)
GRID = (66, 116, 151)
SHIP = (105, 139, 158)
HIT = (235, 83, 75)
MISS = (170, 197, 211)
GREEN = (77, 190, 133)
GOLD = (244, 190, 75)

pygame.init()
screen = pygame.display.set_mode((WIDTH, HEIGHT))
pygame.display.set_caption("Морской бой — LAN")
clock = pygame.time.Clock()
FONT = pygame.font.SysFont("arial", 20)
SMALL = pygame.font.SysFont("arial", 16)
BIG = pygame.font.SysFont("arial", 34, bold=True)
TITLE = pygame.font.SysFont("arial", 46, bold=True)


def draw_text(surface, text, x, y, font=FONT, color=WHITE, center=False):
    img = font.render(str(text), True, color)
    rect = img.get_rect()
    if center:
        rect.center = (x, y)
    else:
        rect.topleft = (x, y)
    surface.blit(img, rect)


def button(surface, rect, label, mouse, active=True):
    hovered = rect.collidepoint(mouse) and active
    color = (37, 112, 160) if hovered else (25, 78, 119)
    if not active:
        color = (45, 62, 77)
    pygame.draw.rect(surface, color, rect, border_radius=10)
    pygame.draw.rect(surface, (78, 145, 183), rect, 2, border_radius=10)
    draw_text(surface, label, rect.centerx, rect.centery, FONT, WHITE if active else MUTED, True)
    return hovered


def make_fleet():
    # 10x10; корабли не соприкасаются даже углами.
    ships = [4, 3, 3, 2, 2, 2, 1, 1, 1, 1]
    while True:
        occupied = set()
        result = []
        for length in ships:
            placed = False
            for _ in range(500):
                horizontal = random.choice([True, False])
                x = random.randrange(10 - length + 1 if horizontal else 10)
                y = random.randrange(10 if horizontal else 10 - length + 1)
                cells = {(x + i, y) if horizontal else (x, y + i) for i in range(length)}
                halo = {(cx + dx, cy + dy) for cx, cy in cells
                        for dx in (-1, 0, 1) for dy in (-1, 0, 1)}
                if not (halo & occupied):
                    occupied |= cells
                    result.append(cells)
                    placed = True
                    break
            if not placed:
                break
        if len(result) == len(ships):
            return result


class RelayServer:
    """Мини-сервер: принимает ровно одного второго игрока и пересылает JSON-сообщения."""
    def __init__(self, port=PORT):
        self.port = port
        self.sock = None
        self.peer = None
        self.running = False
        self.queue = []
        self.lock = threading.Lock()
        self.thread = None
        self.error = None

    def start(self):
        self.running = True
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _put(self, item):
        with self.lock:
            self.queue.append(item)

    def poll(self):
        with self.lock:
            items = self.queue[:]
            self.queue.clear()
        return items

    def _send(self, conn, obj):
        conn.sendall((json.dumps(obj) + "\n").encode("utf-8"))

    def _run(self):
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.sock.bind(("0.0.0.0", self.port))
            self.sock.listen(1)
            self.sock.settimeout(0.5)
            self._put({"type": "server_ready"})
            while self.running and self.peer is None:
                try:
                    conn, addr = self.sock.accept()
                    conn.settimeout(None)
                    self.peer = conn
                    self._put({"type": "peer_connected", "address": addr[0]})
                except socket.timeout:
                    continue
            if not self.running or self.peer is None:
                return
            buffer = b""
            while self.running:
                data = self.peer.recv(4096)
                if not data:
                    break
                buffer += data
                while b"\n" in buffer:
                    line, buffer = buffer.split(b"\n", 1)
                    if line.strip():
                        try:
                            obj = json.loads(line.decode("utf-8"))
                            self._put({"type": "from_peer", "data": obj})
                        except Exception:
                            pass
            self._put({"type": "peer_disconnected"})
        except Exception as exc:
            self.error = str(exc)
            self._put({"type": "server_error", "message": self.error})

    def send(self, obj):
        if self.peer:
            self._send(self.peer, obj)

    def stop(self):
        self.running = False
        for item in (self.peer, self.sock):
            try:
                if item:
                    item.shutdown(socket.SHUT_RDWR)
                    item.close()
            except Exception:
                pass


class LanClient:
    def __init__(self, host, port=PORT):
        self.host = host
        self.port = port
        self.sock = None
        self.queue = []
        self.lock = threading.Lock()
        self.running = False
        self.error = None

    def connect(self):
        self.sock = socket.create_connection((self.host, self.port), timeout=6)
        self.sock.settimeout(None)
        self.running = True
        threading.Thread(target=self._reader, daemon=True).start()

    def _reader(self):
        buffer = b""
        try:
            while self.running:
                data = self.sock.recv(4096)
                if not data:
                    break
                buffer += data
                while b"\n" in buffer:
                    line, buffer = buffer.split(b"\n", 1)
                    if line.strip():
                        obj = json.loads(line.decode("utf-8"))
                        with self.lock:
                            self.queue.append(obj)
        except Exception as exc:
            self.error = str(exc)
        with self.lock:
            self.queue.append({"type": "disconnected"})

    def poll(self):
        with self.lock:
            items = self.queue[:]
            self.queue.clear()
        return items

    def send(self, obj):
        if self.sock and self.running:
            self.sock.sendall((json.dumps(obj) + "\n").encode("utf-8"))

    def close(self):
        self.running = False
        try:
            if self.sock:
                self.sock.shutdown(socket.SHUT_RDWR)
                self.sock.close()
        except Exception:
            pass


class Game:
    def __init__(self):
        self.state = "menu"
        self.role = None
        self.server = None
        self.client = None
        self.status = "Создайте комнату или подключитесь к другу."
        self.ip_text = "192.168.1.10"
        self.input_active = False
        self.fleet = make_fleet()
        self.my_shots = set()
        self.incoming = {}
        self.turn = False
        self.started = False
        self.finished = False
        self.message = ""
        self.last_shot = None
        self.peer_ip = ""

    def network_send(self, obj):
        try:
            if self.role == "host":
                self.server.send(obj)
            else:
                self.client.send(obj)
        except Exception as exc:
            self.status = "Ошибка отправки: " + str(exc)

    def start_host(self):
        self.role = "host"
        self.server = RelayServer()
        self.server.start()
        self.state = "waiting"
        self.status = "Запускаем комнату…"

    def start_client(self):
        self.role = "client"
        self.status = "Подключение…"
        try:
            self.client = LanClient(self.ip_text.strip())
            self.client.connect()
            self.state = "waiting"
            self.network_send({"type": "hello"})
            self.status = "Подключено. Ожидаем начало игры…"
        except Exception as exc:
            self.role = None
            self.state = "menu"
            self.status = "Не удалось подключиться: " + str(exc)

    def process_network(self):
        if self.role == "host" and self.server:
            events = self.server.poll()
            for event in events:
                if event["type"] == "server_ready":
                    self.status = f"Комната создана. Порт {PORT}. Ожидаем второго игрока…"
                elif event["type"] == "peer_connected":
                    self.peer_ip = event.get("address", "")
                    self.status = "Игрок подключился. Игра начинается!"
                    self.started = True
                    self.turn = True
                    self.state = "game"
                    self.network_send({"type": "start", "host_first": True})
                elif event["type"] == "from_peer":
                    self.handle_message(event["data"])
                elif event["type"] in ("peer_disconnected", "server_error"):
                    self.status = event.get("message", "Соединение потеряно.")
                    if self.state == "game":
                        self.finished = True
                        self.message = "Соединение потеряно"
        elif self.role == "client" and self.client:
            for event in self.client.poll():
                self.handle_message(event)

    def handle_message(self, msg):
        kind = msg.get("type")
        if kind == "hello" and self.role == "host":
            self.status = "Игрок подключился. Игра начинается!"
            self.started = True
            self.turn = True
            self.state = "game"
            self.network_send({"type": "start", "host_first": True})
        elif kind == "start" and self.role == "client":
            self.started = True
            self.turn = False
            self.state = "game"
            self.status = "Ваш ход будет после хода соперника."
        elif kind == "shot":
            x, y = int(msg["x"]), int(msg["y"])
            hit = any((x, y) in ship for ship in self.fleet)
            self.incoming[(x, y)] = "hit" if hit else "miss"
            sunk = False
            if hit:
                for ship in self.fleet:
                    if (x, y) in ship and all(c in self.incoming and self.incoming[c] == "hit" for c in ship):
                        sunk = True
            all_cells = set().union(*self.fleet)
            won = all(c in self.incoming and self.incoming[c] == "hit" for c in all_cells)
            self.network_send({"type": "result", "x": x, "y": y, "hit": hit, "sunk": sunk, "won": won})
            self.turn = True
            if won:
                self.finished = True
                self.message = "Вы проиграли!"
            else:
                self.status = "По вам выстрелили: " + ("попадание!" if hit else "мимо.")
        elif kind == "result":
            x, y = int(msg["x"]), int(msg["y"])
            self.my_shots.add((x, y))
            self.shot_results[(x, y)] = "hit" if msg.get("hit") else "miss"
            self.last_shot = (x, y, msg.get("hit", False))
            if msg.get("won"):
                self.finished = True
                self.message = "Вы победили!"
            else:
                self.turn = False
                self.status = "Попадание!" if msg.get("hit") else "Промах. Ход соперника."
                if msg.get("sunk"):
                    self.status += " Корабль потоплен!"
        elif kind == "disconnected":
            self.finished = True
            self.message = "Соперник отключился"

    def draw_board(self, x0, y0, title, own=False):
        draw_text(screen, title, x0 + 170, y0 - 35, FONT, WHITE, True)
        for y in range(10):
            for x in range(10):
                rect = pygame.Rect(x0 + x * CELL, y0 + y * CELL, CELL - 2, CELL - 2)
                pygame.draw.rect(screen, (17, 52, 82), rect, border_radius=3)
                pygame.draw.rect(screen, GRID, rect, 1, border_radius=3)
                if own:
                    if any((x, y) in ship for ship in self.fleet):
                        pygame.draw.rect(screen, SHIP, rect.inflate(-5, -5), border_radius=3)
                    mark = self.incoming.get((x, y))
                else:
                    mark = "hit" if (x, y) in self.my_shots and self.last_shot == (x, y, True) else None
                    if (x, y) in self.my_shots:
                        # Результат выстрела хранится отдельно ниже.
                        mark = self.shot_results.get((x, y), "miss")
                if mark == "hit":
                    pygame.draw.line(screen, HIT, (rect.left + 7, rect.top + 7),
                                     (rect.right - 7, rect.bottom - 7), 4)
                    pygame.draw.line(screen, HIT, (rect.right - 7, rect.top + 7),
                                     (rect.left + 7, rect.bottom - 7), 4)
                elif mark == "miss":
                    pygame.draw.circle(screen, MISS, rect.center, 4)
        for i in range(10):
            draw_text(screen, str(i + 1), x0 + i * CELL + 16, y0 - 22, SMALL, MUTED, True)
            draw_text(screen, chr(65 + i), x0 - 20, y0 + i * CELL + 15, SMALL, MUTED, True)

    def run(self):
        self.shot_results = {}
        running = True
        while running:
            mouse = pygame.mouse.get_pos()
            self.process_network()
            screen.fill(BG)

            if self.state == "menu":
                draw_text(screen, "МОРСКОЙ БОЙ", WIDTH // 2, 105, TITLE, WHITE, True)
                draw_text(screen, "Классическая игра для двух компьютеров в локальной сети", WIDTH // 2, 155, FONT, MUTED, True)
                host_rect = pygame.Rect(350, 235, 300, 58)
                join_rect = pygame.Rect(350, 315, 300, 58)
                button(screen, host_rect, "Создать игру", mouse)
                button(screen, join_rect, "Подключиться", mouse)
                draw_text(screen, "IP компьютера, который создаёт игру:", WIDTH // 2, 415, SMALL, MUTED, True)
                ip_rect = pygame.Rect(350, 438, 300, 48)
                pygame.draw.rect(screen, PANEL, ip_rect, border_radius=8)
                pygame.draw.rect(screen, BLUE if self.input_active else GRID, ip_rect, 2, border_radius=8)
                draw_text(screen, self.ip_text, ip_rect.x + 14, ip_rect.y + 12, FONT)
                draw_text(screen, self.status, WIDTH // 2, 550, SMALL, GOLD, True)
                draw_text(screen, "Оба компьютера должны быть подключены к одной сети Wi-Fi или Ethernet.", WIDTH // 2, 610, SMALL, MUTED, True)

            elif self.state == "waiting":
                draw_text(screen, "МОРСКОЙ БОЙ", WIDTH // 2, 100, TITLE, WHITE, True)
                draw_text(screen, self.status, WIDTH // 2, 250, FONT, GOLD, True)
                if self.role == "host":
                    draw_text(screen, f"Порт: {PORT}", WIDTH // 2, 300, FONT, MUTED, True)
                    draw_text(screen, "Сообщите другу локальный IPv4-адрес этого компьютера.", WIDTH // 2, 345, SMALL, WHITE, True)
                    draw_text(screen, "В Windows его можно узнать командой ipconfig.", WIDTH // 2, 375, SMALL, MUTED, True)
                else:
                    draw_text(screen, "Если подключение не удаётся, проверьте IP и разрешите игру в брандмауэре Windows.", WIDTH // 2, 330, SMALL, MUTED, True)
                draw_text(screen, "Ожидание…", WIDTH // 2, 470, BIG, WHITE, True)

            elif self.state == "game":
                draw_text(screen, "МОРСКОЙ БОЙ", WIDTH // 2, 55, BIG, WHITE, True)
                draw_text(screen, "Поле соперника — нажмите клетку, чтобы выстрелить", 350, 120, SMALL, MUTED, True)
                self.draw_board(BOARD_X, BOARD_Y, "ВАШИ КОРАБЛИ", own=True)
                self.draw_board(RIGHT_X, BOARD_Y, "ПОЛЕ СОПЕРНИКА", own=False)
                # Второе поле всегда интерактивно; результаты выстрелов отображаются на нём.
                turn_text = "ВАШ ХОД — выберите клетку" if self.turn and not self.finished else "ХОД СОПЕРНИКА"
                if self.finished:
                    turn_text = self.message
                draw_text(screen, turn_text, WIDTH // 2, 585, FONT, GREEN if self.turn else GOLD, True)
                draw_text(screen, self.status, WIDTH // 2, 625, SMALL, MUTED, True)
                draw_text(screen, "Корабли: 1×4, 2×3, 3×2, 4×1", WIDTH // 2, 665, SMALL, MUTED, True)

            for event in pygame.event.get():
                if event.type == pygame.QUIT:
                    running = False
                elif event.type == pygame.MOUSEBUTTONDOWN and event.button == 1:
                    if self.state == "menu":
                        if pygame.Rect(350, 235, 300, 58).collidepoint(event.pos):
                            self.start_host()
                        elif pygame.Rect(350, 315, 300, 58).collidepoint(event.pos):
                            self.start_client()
                        elif pygame.Rect(350, 438, 300, 48).collidepoint(event.pos):
                            self.input_active = True
                        else:
                            self.input_active = False
                    elif self.state == "game" and self.turn and not self.finished:
                        mx, my = event.pos
                        gx = (mx - RIGHT_X) // CELL
                        gy = (my - BOARD_Y) // CELL
                        if 0 <= gx < 10 and 0 <= gy < 10 and RIGHT_X <= mx < RIGHT_X + CELL * 10 and BOARD_Y <= my < BOARD_Y + CELL * 10:
                            if (gx, gy) not in self.my_shots:
                                self.turn = False
                                self.network_send({"type": "shot", "x": gx, "y": gy})
                elif event.type == pygame.KEYDOWN and self.state == "menu" and self.input_active:
                    if event.key == pygame.K_RETURN:
                        self.input_active = False
                    elif event.key == pygame.K_BACKSPACE:
                        self.ip_text = self.ip_text[:-1]
                    elif event.unicode and (event.unicode.isdigit() or event.unicode == "."):
                        self.ip_text += event.unicode
            # Repaint enemy board with all recorded shot outcomes after drawing.
            if self.state == "game":
                # draw_board reads shot_results; update happens in network handler.
                pass
            pygame.display.flip()
            clock.tick(FPS)

        if self.server:
            self.server.stop()
        if self.client:
            self.client.close()
        pygame.quit()


if __name__ == "__main__":
    Game().run()
