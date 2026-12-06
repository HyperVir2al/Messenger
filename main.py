import codecs
import queue
import re
import socket
import threading
import time
import tkinter as tk
from tkinter import messagebox, scrolledtext, ttk

DEFAULT_PORT = 5000
ENCODING = "utf-8"
BUFFER_SIZE = 4096
ALIVE_INTERVAL = 5
ALIVE_TIMEOUT = 15
PING_TIMEOUT = 2.0
CONNECT_TIMEOUT = 5.0

JOIN_RE = re.compile(r"^\[Система\]: (.+) вошел в чат$")
LEAVE_RE = re.compile(r"^\[Система\]: (.+) покинул чат$")


def get_local_ip() -> str:

    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except OSError:
        try:
            return socket.gethostbyname(socket.gethostname())
        except OSError:
            return "127.0.0.1"
    finally:
        s.close()


def close_socket(sock) -> None:




    if sock is None:
        return
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    try:
        sock.close()
    except OSError:
        pass





#сервер

class ChatServer:

    def __init__(self, port: int, events: queue.Queue):
        self.port = port
        self.events = events
        self.running = False
        self.tcp_sock = None
        self.udp_sock = None
        self.clients = {}
        self.alive = {}
        self.lock = threading.Lock()

    def note(self, text: str) -> None:
        self.events.put(("system", f"Сервер: {text}"))

    def start(self) -> None:

        tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            tcp.bind(("0.0.0.0", self.port))
            tcp.listen()
            udp.bind(("0.0.0.0", self.port))
        except OSError:
            tcp.close()
            udp.close()
            raise

        tcp.settimeout(1.0)
        udp.settimeout(1.0)
        self.tcp_sock, self.udp_sock = tcp, udp
        self.running = True
        threading.Thread(target=self._accept_loop, daemon=True).start()
        threading.Thread(target=self._udp_loop, daemon=True).start()

    def stop(self) -> None:
        if not self.running:
            return
        self.running = False
        close_socket(self.tcp_sock)
        close_socket(self.udp_sock)
        with self.lock:
            conns = list(self.clients)
            self.clients.clear()
            self.alive.clear()
        for conn in conns:
            close_socket(conn)

    def _accept_loop(self) -> None:
        while self.running:
            try:
                conn, addr = self.tcp_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            conn.settimeout(None)
            with self.lock:
                self.clients[conn] = None
            self.note(f"подключился {addr[0]}:{addr[1]}")
            threading.Thread(target=self._client_loop, args=(conn, addr), daemon=True).start()

    def _client_loop(self, conn, addr) -> None:
        decoder = codecs.getincrementaldecoder(ENCODING)(errors="replace")
        buf = ""
        nick = None
        said_goodbye = False
        try:
            while self.running:




                data = conn.recv(BUFFER_SIZE)




                if not data:
                    break
                buf += decoder.decode(data)

                while "\n" in buf:
                    line, buf = buf.split("\n", 1)
                    line = line.strip()
                    if not line:
                        continue
                    m = JOIN_RE.match(line)
                    if m:
                        nick = m.group(1)
                        with self.lock:
                            if conn in self.clients:
                                self.clients[conn] = nick
                    if LEAVE_RE.match(line):
                        said_goodbye = True
                    self._broadcast(line, exclude=conn)
        except OSError:
            pass
        finally:
            with self.lock:
                was_known = self.clients.pop(conn, 0) != 0
                if nick:
                    self.alive.pop(nick, None)
            close_socket(conn)
            if self.running and was_known:
                self.note(f"отключился {addr[0]}:{addr[1]}")
                if nick and not said_goodbye:
                    self._broadcast(f"[Система]: {nick} потерял соединение")

    def _broadcast(self, line: str, exclude=None) -> None:
        data = (line + "\n").encode(ENCODING)
        with self.lock:
            targets = [c for c in self.clients if c is not exclude]
        for conn in targets:
            try:
                conn.sendall(data)
            except OSError:
                close_socket(conn)



    def _udp_loop(self) -> None:
        while self.running:
            try:
                data, addr = self.udp_sock.recvfrom(1024)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue
            except OSError:
                break
            text = data.decode(ENCODING, errors="replace").strip()
            try:
                if text.startswith("PING:"):

                    self.udp_sock.sendto(b"PONG:" + data[5:], addr)
                elif text.startswith("ALIVE:"):
                    nick = text[6:].strip()
                    if nick:
                        now = time.time()
                        with self.lock:
                            self.alive[nick] = now

                            for name in [n for n, t in self.alive.items() if now - t > ALIVE_TIMEOUT]:
                                del self.alive[name]
                            users = sorted(self.alive)
                        self.udp_sock.sendto(("USERS:" + ",".join(users)).encode(ENCODING), addr)
            except OSError:
                continue





#сеть
class ChatClient:

    def __init__(self, events: queue.Queue):
        self.events = events
        self.nick = ""
        self.host = ""
        self.port = 0
        self.sock = None
        self.udp = None
        self._stop = threading.Event()
        self._stop.set()
        self._lock = threading.Lock()
        self._ping_ts = None

    @property
    def connected(self) -> bool:
        return self.sock is not None and not self._stop.is_set()


    def connect_async(self, nick: str, host: str, port: int) -> None:

        self.nick, self.host, self.port = nick, host, port
        threading.Thread(target=self._connect, daemon=True).start()

    def _connect(self) -> None:
        host, port = self.host, self.port
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(CONNECT_TIMEOUT)
        try:
            sock.connect((host, port))
        except socket.gaierror:
            sock.close()
            self.events.put(("failed", f"Неверный адрес сервера: {host}"))
            return
        except socket.timeout:
            sock.close()
            self.events.put(("failed", f"Таймаут: сервер {host}:{port} не отвечает. "
                                       f"Проверьте IP, порт и брандмауэр."))
            return
        except ConnectionRefusedError:
            sock.close()
            self.events.put(("failed", f"Сервер {host}:{port} недоступен (отказ в соединении)."))
            return
        except OSError as e:
            sock.close()
            self.events.put(("failed", f"Ошибка подключения: {e}"))
            return

        sock.settimeout(None)
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp.settimeout(1.0)
        stop = threading.Event()
        with self._lock:
            self.sock, self.udp, self._stop = sock, udp, stop
        threading.Thread(target=self._recv_loop, args=(sock, stop), daemon=True).start()
        threading.Thread(target=self._udp_recv_loop, args=(udp, stop), daemon=True).start()
        threading.Thread(target=self._alive_loop, args=(udp, stop), daemon=True).start()
        self.events.put(("connected", host, port))
        self.send(f"[Система]: {self.nick} вошел в чат")

    def _teardown(self, stop: threading.Event) -> bool:
        with self._lock:
            if stop.is_set():
                return False
            stop.set()
            sock, udp = self.sock, self.udp
            self.sock = self.udp = None
        close_socket(sock)
        close_socket(udp)
        return True

    def disconnect(self) -> None:
        if not self.connected:
            return
        self.send(f"[Система]: {self.nick} покинул чат")
        self._teardown(self._stop)


    def send(self, text: str) -> bool:
        with self._lock:
            sock, stop = self.sock, self._stop
        if sock is None or stop.is_set():
            return False
        try:
            sock.sendall((text + "\n").encode(ENCODING))
            return True
        except OSError as e:
            if self._teardown(stop):
                self.events.put(("lost", f"Ошибка отправки сообщения: {e}"))
            return False

    def _recv_loop(self, sock, stop) -> None:

        decoder = codecs.getincrementaldecoder(ENCODING)(errors="replace")
        buf = ""
        reason = "Сервер закрыл соединение."
        while not stop.is_set():
            try:
                data = sock.recv(BUFFER_SIZE)
            except ConnectionResetError:
                reason = "Соединение разорвано сервером."
                break
            except OSError as e:
                reason = f"Ошибка получения данных: {e}"
                break
            if not data:
                break
            buf += decoder.decode(data)
            while "\n" in buf:
                line, buf = buf.split("\n", 1)
                line = line.strip()
                if line:
                    self.events.put(("msg", line))
        if self._teardown(stop):
            self.events.put(("lost", reason))


    def _alive_loop(self, udp, stop) -> None:

        while not stop.is_set():
            try:
                udp.sendto(f"ALIVE:{self.nick}".encode(ENCODING), (self.host, self.port))
            except OSError:
                pass
            stop.wait(ALIVE_INTERVAL)

    def _udp_recv_loop(self, udp, stop) -> None:

        while not stop.is_set():
            try:
                data, _ = udp.recvfrom(2048)
            except socket.timeout:
                continue
            except ConnectionResetError:
                continue
            except OSError:
                break
            text = data.decode(ENCODING, errors="replace")
            if text.startswith("USERS:"):
                names = [n for n in text[6:].split(",") if n]
                self.events.put(("users", names))
            elif text.startswith("PONG:"):
                try:
                    sent = float(text[5:])
                except ValueError:
                    continue
                if sent == self._ping_ts:
                    self._ping_ts = None
                    rtt = (time.perf_counter() - sent) * 1000
                    self.events.put(("system", f"Ответ получен. Пинг: {round(rtt, 1):g} мс."))

    def ping(self) -> None:
        """/ping: отправляем UDP-запрос и ждём PONG (ответ придёт в _udp_recv_loop)."""
        with self._lock:
            udp = self.udp
        if udp is None or not self.connected:
            self.events.put(("system", "Нет подключения к серверу."))
            return
        ts = time.perf_counter()
        self._ping_ts = ts
        try:
            udp.sendto(f"PING:{ts!r}".encode(ENCODING), (self.host, self.port))
        except OSError as e:
            self.events.put(("system", f"Не удалось отправить ping: {e}"))
            return

        def timeout():
            if self._ping_ts == ts:
                self._ping_ts = None
                self.events.put(("system", "Ответ на ping не получен "
                                           "(сервер недоступен или не поддерживает UDP)."))

        timer = threading.Timer(PING_TIMEOUT, timeout)
        timer.daemon = True
        timer.start()










class App:
    COLORS = {"off": "#d32f2f", "wait": "#f9a825", "on": "#2e7d32"}

    def __init__(self, root: tk.Tk):
        self.root = root
        root.title("Сетевой мессенджер")
        root.geometry("820x560")
        root.minsize(680, 440)

        self.events = queue.Queue()
        self.client = ChatClient(self.events)
        self.server = None

        self.nick_var = tk.StringVar(value="newuser")
        self.host_var = tk.StringVar(value="127.0.0.1")
        self.port_var = tk.StringVar(value=str(DEFAULT_PORT))
        self.srv_port_var = tk.StringVar(value=str(DEFAULT_PORT))
        self.msg_var = tk.StringVar()

        self._build_ui()
        self.set_status("off", "Не подключено")
        self.add_system("Подключитесь к существующему чату или создайте свой. "
                        "Команды: /ping, /exit, /help")
        root.protocol("WM_DELETE_WINDOW", self.on_close)
        self.poll_events()

    #интерфейс
    def _build_ui(self) -> None:
        pad = {"padx": 4, "pady": 4}


        conn = ttk.LabelFrame(self.root, text="Подключиться к чату")
        conn.pack(fill="x", padx=8, pady=(8, 4))
        ttk.Label(conn, text="Ник:").grid(row=0, column=0, **pad)
        self.nick_entry = ttk.Entry(conn, textvariable=self.nick_var, width=14)
        self.nick_entry.grid(row=0, column=1, **pad)
        ttk.Label(conn, text="IP сервера:").grid(row=0, column=2, **pad)
        self.host_entry = ttk.Entry(conn, textvariable=self.host_var, width=16)
        self.host_entry.grid(row=0, column=3, **pad)
        ttk.Label(conn, text="Порт:").grid(row=0, column=4, **pad)
        self.port_entry = ttk.Entry(conn, textvariable=self.port_var, width=7)
        self.port_entry.grid(row=0, column=5, **pad)
        self.connect_btn = ttk.Button(conn, text="Подключиться", command=self.connect)
        self.connect_btn.grid(row=0, column=6, **pad)
        self.disconnect_btn = ttk.Button(conn, text="Отключиться", command=self.disconnect,
                                         state="disabled")
        self.disconnect_btn.grid(row=0, column=7, **pad)


        status = ttk.Frame(conn)
        status.grid(row=0, column=8, padx=(12, 4))
        self.led = tk.Canvas(status, width=16, height=16, highlightthickness=0)
        self.led_dot = self.led.create_oval(2, 2, 14, 14, fill=self.COLORS["off"], outline="")
        self.led.pack(side="left")
        self.status_label = ttk.Label(status, text="")
        self.status_label.pack(side="left", padx=4)


        srv = ttk.LabelFrame(self.root, text="Создать свой чат (запустить сервер)")
        srv.pack(fill="x", padx=8, pady=4)
        ttk.Label(srv, text="Порт сервера:").grid(row=0, column=0, **pad)
        self.srv_port_entry = ttk.Entry(srv, textvariable=self.srv_port_var, width=7)
        self.srv_port_entry.grid(row=0, column=1, **pad)
        self.start_btn = ttk.Button(srv, text="Создать чат", command=self.start_server)
        self.start_btn.grid(row=0, column=2, **pad)
        self.stop_btn = ttk.Button(srv, text="Остановить сервер", command=self.stop_server,
                                   state="disabled")
        self.stop_btn.grid(row=0, column=3, **pad)
        self.srv_label = ttk.Label(srv, text="Сервер не запущен")
        self.srv_label.grid(row=0, column=4, padx=12)


        bottom = ttk.Frame(self.root)
        bottom.pack(side="bottom", fill="x", padx=8, pady=(4, 8))
        self.msg_entry = ttk.Entry(bottom, textvariable=self.msg_var)
        self.msg_entry.pack(side="left", fill="x", expand=True, padx=(0, 6))
        self.msg_entry.bind("<Return>", lambda e: self.send_message())
        self.send_btn = ttk.Button(bottom, text="Отправить", command=self.send_message)
        self.send_btn.pack(side="left")


        center = ttk.Frame(self.root)
        center.pack(fill="both", expand=True, padx=8, pady=4)

        self.chat = scrolledtext.ScrolledText(center, wrap="word", state="disabled",
                                              font=("Segoe UI", 10))
        self.chat.pack(side="left", fill="both", expand=True)
        self.chat.tag_config("time", foreground="#888888")
        self.chat.tag_config("system", foreground="#777777", font=("Segoe UI", 10, "italic"))
        self.chat.tag_config("own", foreground="#1a5fb4")

        side = ttk.LabelFrame(center, text="Онлайн")
        side.pack(side="left", fill="y", padx=(8, 0))
        self.users_box = tk.Listbox(side, width=18, activestyle="none")
        self.users_box.pack(fill="both", expand=True, padx=4, pady=4)


    def append(self, text: str, tag: str = "") -> None:
        self.chat.configure(state="normal")
        self.chat.insert("end", time.strftime("[%H:%M] "), "time")
        self.chat.insert("end", text + "\n", tag)
        self.chat.configure(state="disabled")
        self.chat.see("end")

    def add_system(self, text: str) -> None:
        self.append(f"Система: {text}", "system")

    def set_status(self, state: str, text: str) -> None:
        self.led.itemconfig(self.led_dot, fill=self.COLORS[state])
        self.status_label.configure(text=text)

    def set_users(self, names) -> None:
        self.users_box.delete(0, "end")
        for n in names:
            self.users_box.insert("end", n + ("  (вы)" if n == self.client.nick else ""))

    def set_connected_ui(self, connected: bool) -> None:
        """Блокирует/разблокирует поля, пока идёт соединение."""
        for w in (self.nick_entry, self.host_entry, self.port_entry):
            w.configure(state="disabled" if connected else "normal")
        self.connect_btn.configure(state="disabled" if connected else "normal")
        self.disconnect_btn.configure(state="normal" if connected else "disabled")


    def poll_events(self) -> None:
        try:
            while True:
                self.handle_event(self.events.get_nowait())
        except queue.Empty:
            pass
        self.root.after(100, self.poll_events)

    def handle_event(self, ev) -> None:
        kind = ev[0]
        if kind == "msg":
            text = ev[1]
            self.append(text, "system" if text.startswith("[Система]") else "")
        elif kind == "system":
            self.add_system(ev[1])
        elif kind == "users":
            self.set_users(ev[1])
        elif kind == "connected":
            self.set_status("on", f"Подключено к {ev[1]}:{ev[2]}")
            self.set_connected_ui(True)
            self.add_system(f"Подключено к {ev[1]}:{ev[2]}")
            self.msg_entry.focus_set()
        elif kind == "failed":
            self.set_status("off", "Не подключено")
            self.set_connected_ui(False)
            self.add_system(ev[1])
        elif kind == "lost":
            self.set_status("off", "Соединение потеряно")
            self.set_connected_ui(False)
            self.set_users([])
            self.add_system(f"Соединение потеряно. {ev[1]}")


    @staticmethod
    def parse_port(value: str):
        try:
            port = int(value.strip())
        except ValueError:
            return None
        return port if 1 <= port <= 65535 else None

    def connect(self) -> None:
        nick = self.nick_var.get().replace(",", " ").strip()[:20]
        host = self.host_var.get().strip()
        port = self.parse_port(self.port_var.get())
        if not nick:
            messagebox.showwarning("Ошибка", "Введите ник.")
            return
        if not host:
            messagebox.showwarning("Ошибка", "Введите IP-адрес сервера.")
            return
        if port is None:
            messagebox.showwarning("Ошибка", "Порт должен быть числом от 1 до 65535.")
            return
        self.nick_var.set(nick)
        self.set_status("wait", "Подключение...")
        self.connect_btn.configure(state="disabled")
        self.client.connect_async(nick, host, port)

    def disconnect(self) -> None:
        if self.client.connected:
            self.client.disconnect()
            self.add_system("Вы вышли из чата.")
        self.set_status("off", "Не подключено")
        self.set_connected_ui(False)
        self.set_users([])


    def start_server(self) -> None:
        if self.server is not None:
            return
        port = self.parse_port(self.srv_port_var.get())
        if port is None:
            messagebox.showwarning("Ошибка", "Порт должен быть числом от 1 до 65535.")
            return
        if not self.nick_var.get().strip():
            messagebox.showwarning("Ошибка", "Введите ник - вы тоже будете участником чата.")
            return
        server = ChatServer(port, self.events)
        try:
            server.start()
        except OSError as e:
            messagebox.showerror("Не удалось запустить сервер",
                                 f"Порт {port} недоступен (возможно, уже занят).\n{e}")
            return
        self.server = server
        self.start_btn.configure(state="disabled")
        self.srv_port_entry.configure(state="disabled")
        self.stop_btn.configure(state="normal")
        ip = get_local_ip()
        self.srv_label.configure(text=f"Работает: {ip}:{port}")
        self.add_system(f"Чат создан. Остальные подключаются по адресу {ip}, порт {port}.")


        if self.client.connected:
            self.disconnect()
        self.host_var.set("127.0.0.1")
        self.port_var.set(str(port))
        self.connect()

    def stop_server(self) -> None:
        if self.server is None:
            return
        if self.client.connected and self.client.host == "127.0.0.1" \
                and self.client.port == self.server.port:
            self.disconnect()           # сначала выходим сами, чтобы не было «потери связи»
        self.server.stop()
        self.server = None
        self.start_btn.configure(state="normal")
        self.srv_port_entry.configure(state="normal")
        self.stop_btn.configure(state="disabled")
        self.srv_label.configure(text="Сервер не запущен")
        self.add_system("Сервер остановлен.")


    def send_message(self) -> None:
        text = self.msg_var.get().strip()
        if not text:
            return
        low = text.lower()
        if low == "/ping":
            self.msg_var.set("")
            self.client.ping()
            return
        if low == "/exit":
            self.msg_var.set("")
            self.disconnect()
            return
        if low == "/help":
            self.msg_var.set("")
            self.add_system("Команды: /ping - проверить задержку (UDP), /exit - выйти из чата.")
            return
        if not self.client.connected:
            self.add_system("Нет подключения к серверу. Сообщение не отправлено.")
            return          # текст остаётся в поле - пользователь его не теряет
        if self.client.send(f"{self.client.nick}: {text}"):
            self.append(f"{self.client.nick}: {text}", "own")
            self.msg_var.set("")        # поле очищается только после успешной отправки
        self.msg_entry.focus_set()


    def on_close(self) -> None:
        try:
            self.client.disconnect()
            if self.server is not None:
                self.server.stop()
        finally:
            self.root.destroy()


def main() -> None:
    root = tk.Tk()
    App(root)
    root.mainloop()


if __name__ == "__main__":
    main()
