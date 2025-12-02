"""
Sistema de Administración Remota - CLIENTE (Versión FINAL con Web GUI - Sin Permisos + Video)
Requiere: pip install websockets pillow pynput mss aiohttp
"""

import asyncio
import websockets
import json
import socket
import platform
import os
import sys
import subprocess
from datetime import datetime
from io import BytesIO
import base64
from pathlib import Path

# --- Nuevas importaciones para el servidor web local ---
from aiohttp import web
import aiohttp

try:
    from PIL import Image
    from pynput import keyboard, mouse
    import mss
except ImportError:
    print("⚠️ Instala las dependencias: pip install websockets pillow pynput mss aiohttp")
    sys.exit(1)

# Puertos
MAIN_SERVER_PORT = 8000
LOCAL_CHAT_HTTP_PORT = 8766 
LOCAL_CHAT_WEBSOCKET_PORT = 8767 
LOCAL_VIDEO_WEBSOCKET_PORT = 8768 # <-- FALTABA ESTO

class RemoteClient:
    def __init__(self, server_host='localhost'):
        self.server_host = server_host
        self.client_id = f"{platform.node()}_{socket.gethostname()}"
        self.client_name = platform.node()
        self.client_ip = self.get_local_ip()
        
        self.main_websocket = None
        self.local_websocket = None
        self.local_video_websocket = None # <-- FALTABA ESTO
        
        self.to_browser_queue = asyncio.Queue()
        self.to_server_queue = asyncio.Queue()
        self.to_local_video_queue = asyncio.Queue() # <-- FALTABA ESTO
        
        self.input_blocked = False
        self.keyboard_listener = None
        self.mouse_listener = None
        self.is_streaming = False
        self.streaming_task = None
        self.current_file = None
        
    def get_local_ip(self):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except:
            return "127.0.0.1"

    # ===================================================================
    # TAREA 1: Conexión al Servidor Principal
    # ===================================================================
    async def run_main_client_connection(self):
        uri = f"ws://{self.server_host}:{MAIN_SERVER_PORT}/ws/client"
        while True:
            try:
                print(f"🔌 Conectando a {uri}...")
                async with websockets.connect(uri) as websocket:
                    self.main_websocket = websocket
                    print("✓ Conectado al servidor principal.")
                    await self.register_with_server()
                    consumer_task = asyncio.create_task(self.main_consumer())
                    producer_task = asyncio.create_task(self.main_producer())
                    await asyncio.gather(consumer_task, producer_task)
            except Exception as e:
                print(f"❌ Error de conexión principal: {e}")
                self.main_websocket = None
                await asyncio.sleep(5)

    async def register_with_server(self):
        register_data = {
            'type': 'register',
            'client_id': self.client_id,
            'client_name': self.client_name,
            'client_ip': self.client_ip,
            'os': platform.system(),
            'os_version': platform.version()
        }
        await self.main_websocket.send(json.dumps(register_data))
        response = await self.main_websocket.recv()
        print(f"Server response: {response}")

    async def main_consumer(self):
        async for message in self.main_websocket:
            await self.process_command(message)

    async def main_producer(self):
        while True:
            message = await self.to_server_queue.get()
            if self.main_websocket:
                try:
                    await self.main_websocket.send(json.dumps({
                        'type': 'chat_message',
                        'message': message
                    }))
                except Exception as e:
                    print(f"Error enviando al servidor principal: {e}")

    # ===================================================================
    # TAREA 2: Servidor WebSocket Local (Chat)
    # ===================================================================
    async def run_local_websocket_server(self):
        print(f"🖥️ Iniciando Chat WS en ws://localhost:{LOCAL_CHAT_WEBSOCKET_PORT}")
        try:
            server = await websockets.serve(self.local_chat_handler, "localhost", LOCAL_CHAT_WEBSOCKET_PORT)
            await server.wait_closed()
        except OSError as e:
            print(f"❌ ERROR Chat WS: {e}")

    async def local_chat_handler(self, websocket):
        self.local_websocket = websocket
        consumer_task = asyncio.create_task(self.local_consumer(websocket))
        producer_task = asyncio.create_task(self.local_producer(websocket))
        await asyncio.gather(consumer_task, producer_task)

    async def local_consumer(self, websocket):
        """Escucha mensajes del navegador local (lo que escribe el usuario)"""
        try:
            async for message in websocket:
                # print(f"DEBUG: Mensaje recibido del navegador: {message}") # Descomenta si necesitas ver todo
                try:
                    data = json.loads(message)
                    msg_type = data.get('type')
                    
                    # Verificamos explícitamente los dos comandos de control
                    if msg_type == 'request_admin_screen':
                        print("📤 Reenviando solicitud de pantalla al servidor...")
                        if self.main_websocket:
                            await self.main_websocket.send(json.dumps(data))
                            
                    elif msg_type == 'stop_admin_stream':
                        print("🛑 Reenviando orden de DETENER al servidor...")
                        if self.main_websocket:
                            await self.main_websocket.send(json.dumps(data))

                    elif msg_type == 'stop_peer_stream':
                        print("🛑 Reenviando orden de DETENER al servidor...")
                        if self.main_websocket:
                            await self.main_websocket.send(json.dumps(data))
                            
                    else:
                        # Si es JSON pero no es un comando de control, asumimos que es un mensaje complejo?
                        # Por ahora lo tratamos como chat si no cae en los anteriores
                        await self.to_server_queue.put(message)
                        
                except json.JSONDecodeError:
                    # Si no es JSON, es un mensaje de chat normal (texto plano)
                    await self.to_server_queue.put(message)
                    
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            self.local_websocket = None

    async def local_producer(self, websocket):
        try:
            while True:
                message = await self.to_browser_queue.get()
                await websocket.send(message)
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            self.local_websocket = None

    # ===================================================================
    # TAREA 3: Servidor HTTP Local (Archivos)
    # ===================================================================
    async def run_http_server(self):
        app = web.Application()
        app.router.add_get('/', self.handle_html)
        app.router.add_get('/chat.html', self.handle_html)
        app.router.add_get('/chat.css', self.handle_css)
        app.router.add_get('/chat.js', self.handle_js)
        app.router.add_post('/upload', self.handle_local_upload)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, 'localhost', LOCAL_CHAT_HTTP_PORT)
        try:
            await site.start()
            print(f"🖥️ Interfaz Web en http://localhost:{LOCAL_CHAT_HTTP_PORT}")
            await asyncio.Event().wait()
        except OSError as e:
            print(f"❌ ERROR HTTP: {e}")

    async def handle_html(self, request): return web.FileResponse(Path(__file__).parent / 'chat.html')
    async def handle_css(self, request): return web.FileResponse(Path(__file__).parent / 'chat.css')
    async def handle_js(self, request): return web.FileResponse(Path(__file__).parent / 'chat.js')
    
    async def handle_local_upload(self, request):
        try:
            reader = await request.multipart()
            field = await reader.next()
            if field is None or not field.filename:
                return web.Response(text="No file", status=400)
            filename = field.filename
            await self.main_websocket.send(json.dumps({'type': 'client_file_start', 'filename': filename}))
            chunk_size = 4096 
            while True:
                chunk = await field.read_chunk(chunk_size)
                if not chunk: break 
                chunk_base64 = base64.b64encode(chunk).decode('utf-8')
                await self.main_websocket.send(json.dumps({'type': 'client_file_chunk', 'chunk': chunk_base64}))
            await self.main_websocket.send(json.dumps({ 'type': 'client_file_end' }))
            return web.Response(text=f"Archivo '{filename}' enviado.")
        except Exception as e:
            return web.Response(text=f"Error: {e}", status=500)

    # ===================================================================
    # TAREA 4: Servidor WebSocket de VIDEO Local (FALTABA ESTO)
    # ===================================================================
    async def run_local_video_server(self):
        print(f"🖥️ Iniciando Video WS en ws://localhost:{LOCAL_VIDEO_WEBSOCKET_PORT}")
        try:
            server = await websockets.serve(self.local_video_handler, "localhost", LOCAL_VIDEO_WEBSOCKET_PORT)
            await server.wait_closed()
        except OSError as e:
            print(f"❌ ERROR Video WS: {e}")

    async def local_video_handler(self, websocket): # path es requerido
        self.local_video_websocket = websocket
        try:
            while True:
                frame_data = await self.to_local_video_queue.get()
                await websocket.send(json.dumps(frame_data))
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            self.local_video_websocket = None

    # ===================================================================
    # Lógica de Comandos
    # ===================================================================
    async def process_command(self, message):
        try:
            data = json.loads(message)
            cmd_type = data['type']
            
            if cmd_type not in ['file_transfer_chunk', 'screen_data', 'admin_screen_data']:
                print(f"\n📨 Comando recibido: {cmd_type}")
            
            if cmd_type == 'capture_screen': await self.capture_screen()
            elif cmd_type == 'start_streaming':
                if not self.is_streaming:
                    self.is_streaming = True
                    self.streaming_task = asyncio.create_task(self.streaming_loop())
            elif cmd_type == 'stop_streaming':
                self.is_streaming = False
                if self.streaming_task: self.streaming_task.cancel()
            elif cmd_type == 'chat_message':
                try:
                    timestamp_str = datetime.fromisoformat(data['timestamp']).strftime('%I:%M %p')
                    data['timestamp'] = timestamp_str
                except: data['timestamp'] = "" 
                await self.to_browser_queue.put(json.dumps(data))
            
            # --- ESTE BLOQUE ES CRUCIAL PARA VER LA PANTALLA DEL ADMIN ---
            elif cmd_type == 'admin_screen_data':
                try:
                    # Poner el fotograma en la cola para que el WebSocket local lo recoja
                    self.to_local_video_queue.put_nowait(data)
                except asyncio.QueueFull: 
                    pass # Si la cola está llena, descartar fotograma (mejor que bloquear)

            elif cmd_type == 'admin_stop_sharing':
                try:
                    # Poner el fotograma en la cola para que el WebSocket local lo recoja
                    self.to_local_video_queue.put_nowait(data)
                except asyncio.QueueFull: 
                    pass # Si la cola está llena, descartar fotograma (mejor que bloquear)

            elif cmd_type == 'admin_reject_request':
                try:
                    # Enviar el mensaje de rechazo al WebSocket de video local (8768)
                    self.to_local_video_queue.put_nowait(data)
                except asyncio.QueueFull: 
                    pass
            # -------------------------------------------------------------

            elif cmd_type == 'lock_input': 
                await self.lock_input()
                await self.to_browser_queue.put(json.dumps({
                    'type': 'lock_screen_state',
                    'locked': True
                }))
            elif cmd_type == 'unlock_input':
                await self.unlock_input()
                await self.to_browser_queue.put(json.dumps({
                    'type': 'lock_screen_state',
                    'locked': False
                }))

            elif cmd_type == 'peer_screen_data':
                try:
                    # Lo enviamos a la misma cola de video local
                    # pero le añadimos una marca para que el JS sepa que es de un compañero
                    data['is_peer'] = True 
                    self.to_local_video_queue.put_nowait(data)
                except asyncio.QueueFull:
                    pass
            elif cmd_type == 'shutdown': await self.shutdown_system()
            elif cmd_type == 'block_websites': await self.block_websites(data['websites'])
            elif cmd_type == 'unblock_website': await self.unblock_website(data['website'])
            elif cmd_type == 'ping_control': await self.control_ping(data['allow'])
            elif cmd_type == 'file_transfer_start': await self.handle_file_start(data)
            elif cmd_type == 'file_transfer_chunk': await self.handle_file_chunk(data)
            elif cmd_type == 'file_transfer_end': await self.handle_file_end()
            elif cmd_type == 'get_blocked_list':
                sites = await self.get_blocked_websites()
                await self.main_websocket.send(json.dumps({'type': 'blocked_list_response', 'sites': sites}))
                
        except json.JSONDecodeError: print("❌ Comando inválido")
        except Exception as e: await self.send_error(f"Error procesando: {e}")

    async def send_error(self, error_message):
        if self.main_websocket:
            await self.main_websocket.send(json.dumps({'type': 'error', 'message': str(error_message), 'timestamp': datetime.now().isoformat()}))
        print(f"❌ {error_message}")

    # --- Funciones de Acción (Sin cambios lógicos, solo compactadas) ---
    async def capture_screen(self):
        try:
            mouse_controller = mouse.Controller()
            with mss.mss() as sct:
                monitor = sct.monitors[1] 
                sct_img = sct.grab(monitor)
            img = Image.frombytes("RGB", sct_img.size, sct_img.bgra, "raw", "BGRX")
            img.thumbnail((1280, 720)) 
            buffer = BytesIO()
            img.save(buffer, format='JPEG', quality=75)
            img_str = base64.b64encode(buffer.getvalue()).decode('utf-8')
            pos = mouse_controller.position
            await self.main_websocket.send(json.dumps({
                'type': 'screen_data', 'image_data': img_str, 'timestamp': datetime.now().isoformat(),
                'mouse_x': pos[0], 'mouse_y': pos[1], 'screen_width': monitor['width'], 'screen_height': monitor['height']
            }))
            print("✓ Pantalla enviada")
        except Exception as e: await self.send_error(f"Error captura: {e}")

    async def streaming_loop(self):
        print("🔴 Iniciando streaming...")
        mouse_controller = mouse.Controller()
        while self.is_streaming:
            try:
                with mss.mss() as sct:
                    monitor = sct.monitors[1]
                    sct_img = sct.grab(monitor)
                img = Image.frombytes("RGB", sct_img.size, sct_img.bgra, "raw", "BGRX")
                img.thumbnail((960, 540)) 
                buffer = BytesIO()
                img.save(buffer, format='JPEG', quality=40)
                img_str = base64.b64encode(buffer.getvalue()).decode('utf-8')
                pos = mouse_controller.position
                payload = {
                    'type': 'screen_data', 'image_data': img_str,
                    'mouse_x': pos[0], 'mouse_y': pos[1], 'screen_width': monitor['width'], 'screen_height': monitor['height']
                }
                await self.main_websocket.send(json.dumps(payload))
                try: self.to_local_video_queue.put_nowait(payload)
                except asyncio.QueueFull: pass
                await asyncio.sleep(0.1) 
            except Exception as e: await asyncio.sleep(1) 
        print("⚫ Streaming detenido.")

    async def lock_input(self):
        if self.input_blocked: return
        try:
            self.input_blocked = True
            def on_press_block(key): pass
            def on_click_block(x, y, button, pressed): pass
            if self.keyboard_listener: self.keyboard_listener.stop()
            if self.mouse_listener: self.mouse_listener.stop()
            self.keyboard_listener = keyboard.Listener(on_press=on_press_block, suppress=True)
            self.mouse_listener = mouse.Listener(on_click=on_click_block, suppress=True)
            self.keyboard_listener.start()
            self.mouse_listener.start()
            print("🔒 Bloqueado")
            await self.main_websocket.send(json.dumps({'type': 'action_completed', 'action': 'lock_input', 'status': 'success'}))
        except Exception as e: await self.send_error(f"Error lock: {e}")

    async def unlock_input(self):
        try:
            self.input_blocked = False
            if self.keyboard_listener: self.keyboard_listener.stop()
            if self.mouse_listener: self.mouse_listener.stop()
            print("🔓 Desbloqueado")
            await self.main_websocket.send(json.dumps({'type': 'action_completed', 'action': 'unlock_input', 'status': 'success'}))
        except Exception as e: await self.send_error(f"Error unlock: {e}")

    async def shutdown_system(self):
        try:
            print("⚠️ Apagando en 10s...")
            await self.main_websocket.send(json.dumps({'type': 'action_completed', 'action': 'shutdown', 'status': 'initiated'}))
            await asyncio.sleep(10)
            if platform.system() == 'Windows': os.system('shutdown /s /t 0')
            elif platform.system() in ['Linux', 'Darwin']: os.system('shutdown -h now')
        except Exception as e: await self.send_error(f"Error shutdown: {e}")

    async def block_websites(self, websites_to_add):
        START = "# BEGIN Remote Admin Block\n"
        END = "# END Remote Admin Block\n"
        try:
            hosts_path = r'C:\Windows\System32\drivers\etc\hosts' if platform.system() == 'Windows' else '/etc/hosts'
            try:
                with open(hosts_path, 'r') as f: lines = f.readlines()
            except FileNotFoundError: lines = []
            
            try:
                start_idx = lines.index(START)
                end_idx = lines.index(END)
            except ValueError:
                if lines and not lines[-1].endswith('\n'): lines.append('\n')
                lines += [START, END]
                start_idx, end_idx = len(lines)-2, len(lines)-1
            
            existing = []
            for i in range(start_idx+1, end_idx):
                parts = lines[i].split()
                if len(parts)>=2 and parts[0]=='127.0.0.1' and not parts[1].startswith('www.'): existing.append(parts[1])
            
            new_lines = []
            for site in websites_to_add:
                site = site.strip()
                if site and site not in existing:
                    new_lines += [f'127.0.0.1 {site}\n', f'127.0.0.1 www.{site}\n']
            
            lines[end_idx:end_idx] = new_lines
            with open(hosts_path, 'w') as f: f.writelines(lines)
            await self.main_websocket.send(json.dumps({'type': 'action_completed', 'action': 'block_websites', 'status': 'success'}))
        except Exception as e: await self.send_error(f"Error hosts: {e}")

    async def unblock_website(self, site_to_remove):
        START = "# BEGIN Remote Admin Block"
        END = "# END Remote Admin Block"
        try:
            hosts_path = r'C:\Windows\System32\drivers\etc\hosts' if platform.system() == 'Windows' else '/etc/hosts'
            with open(hosts_path, 'r') as f: lines = f.readlines()
            
            new_lines = []
            in_block = False
            for line in lines:
                if line.strip() == END: in_block = False
                if in_block:
                    parts = line.split()
                    if len(parts)>=2 and (parts[1] == site_to_remove or parts[1] == f'www.{site_to_remove}'): continue
                if line.strip() == START: in_block = True
                new_lines.append(line)
            
            with open(hosts_path, 'w') as f: f.writelines(new_lines)
            await self.main_websocket.send(json.dumps({'type': 'action_completed', 'action': 'unblock_website', 'website': site_to_remove, 'status': 'success'}))
        except Exception as e: await self.send_error(f"Error unblock: {e}")

    async def get_blocked_websites(self):
        START = "# BEGIN Remote Admin Block"
        END = "# END Remote Admin Block"
        sites = []
        try:
            hosts_path = r'C:\Windows\System32\drivers\etc\hosts' if platform.system() == 'Windows' else '/etc/hosts'
            with open(hosts_path, 'r') as f:
                in_block = False
                for line in f:
                    if line.strip() == END: in_block = False
                    if in_block:
                        parts = line.split()
                        if len(parts)>=2 and parts[0]=='127.0.0.1' and not parts[1].startswith('www.') and parts[1] not in sites: sites.append(parts[1])
                    if line.strip() == START: in_block = True
        except: pass
        return sites

    async def control_ping(self, allow=True):
        try:
            if platform.system() == 'Windows':
                cmd_in = f'netsh advfirewall firewall {"delete" if allow else "add"} rule name="Block Incoming Ping" protocol=icmpv4 dir=in {"" if allow else "action=block"}'
                cmd_out = f'netsh advfirewall firewall {"delete" if allow else "add"} rule name="Block Outgoing Ping" protocol=icmpv4 dir=out {"" if allow else "action=block"}'
            elif platform.system() == 'Linux':
                act = "-D" if allow else "-A"
                cmd_in = f'iptables {act} INPUT -p icmp --icmp-type echo-request -j DROP'
                cmd_out = f'iptables {act} OUTPUT -p icmp --icmp-type echo-request -j DROP'
            else: raise Exception("OS no soportado")
            subprocess.run(cmd_in, shell=True, capture_output=True)
            subprocess.run(cmd_out, shell=True, capture_output=True)
            await self.main_websocket.send(json.dumps({'type': 'action_completed', 'action': 'ping_control', 'status': 'success'}))
        except Exception as e: await self.send_error(f"Error ping: {e}")

    async def handle_file_start(self, data):
        try:
            fname = os.path.basename(data['filename'])
            udir = Path.home() / 'uploads'
            os.makedirs(udir, exist_ok=True)
            self.current_file = open(udir / fname, 'wb')
            print(f"📥 Recibiendo: {fname}")
        except Exception as e: await self.send_error(f"Error file start: {e}")

    async def handle_file_chunk(self, data):
        if self.current_file:
            try: self.current_file.write(base64.b64decode(data['chunk']))
            except Exception as e: await self.send_error(f"Error chunk: {e}")

    async def handle_file_end(self):
        if self.current_file:
            self.current_file.close()
            self.current_file = None
            print("✓ Archivo guardado")
            await self.main_websocket.send(json.dumps({'type': 'action_completed', 'action': 'file_transfer', 'status': 'success'}))

    # ===================================================================
    # RUN
    # ===================================================================
    async def run(self):
        print(f"CLIENTE {self.client_name} ({self.client_ip})")
        tasks = [
            self.run_main_client_connection(),
            self.run_local_websocket_server(),
            self.run_http_server(),
            self.run_local_video_server() # <-- AHORA SI ESTÁ LA TAREA 4
        ]
        await asyncio.gather(*tasks)

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--host', default='192.168.137.36')
    args = parser.parse_args()
    client = RemoteClient(server_host=args.host)
    try: asyncio.run(client.run())
    except KeyboardInterrupt: pass
    except Exception as e: print(f"Error fatal: {e}")