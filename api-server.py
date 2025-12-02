"""
API Backend Integrado - VERSIÓN FINAL (Unificada en FastAPI)
Puerto 8000 (API + Admin WebSocket + Dashboard WebSocket)
"""

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, File, UploadFile, Form
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List, Optional, Dict
import asyncio
import json
import uvicorn
from datetime import datetime
import base64
import socket
import os              
from pathlib import Path

app = FastAPI(title="Remote Admin API")

# Configurar CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ==================== MODELOS ====================

class CommandRequest(BaseModel):
    client_id: str
    action: str
    params: Optional[Dict] = {}

class ChatMessage(BaseModel):
    client_id: str
    message: str

class WebsiteBlock(BaseModel):
    client_id: str
    websites: List[str]

class PingControl(BaseModel):
    client_id: str
    allow: bool

class UnblockRequest(BaseModel):
    client_id: str
    website: str

# ==================== ESTADO GLOBAL ====================

# Almacena los clientes (tipo Python) conectados
connected_clients: Dict[str, Dict] = {} 
# Almacena los dashboards (tipo React) conectados
active_websockets: List[WebSocket] = [] 

active_relays: Dict[str, str] = {}

# ==================== FUNCIONES AUXILIARES ====================

def get_local_ip():
    """Obtiene la IP local de la máquina"""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # No necesita ser alcanzable, solo es para que el SO
        # decida la interfaz de red
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
    except Exception:
        ip = "127.0.0.1" # Fallback a localhost
    finally:
        s.close()
    return ip

async def send_command_to_client(client_id, command):
    """Envía comando a un cliente específico"""
    if client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}
    
    try:
        websocket = connected_clients[client_id]['websocket']
        # Usamos send_json porque es un WebSocket de FastAPI
        await websocket.send_json(command) 
        return {'success': True}
    except Exception as e:
        return {'success': False, 'error': str(e)}

async def broadcast_to_dashboards(event: dict):
    """Envía evento a todos los dashboards conectados"""
    disconnected = []
    for ws in active_websockets:
        try:
            await ws.send_json(event)
        except:
            disconnected.append(ws)
    
    for ws in disconnected:
        if ws in active_websockets:
            active_websockets.remove(ws)

async def process_client_message(client_id, data: dict):
    """Procesa mensajes de clientes Python"""
    try:
        msg_type = data['type']
            
        if msg_type == 'screen_data':
            # 1. Enviar al Dashboard (Como siempre)
            await broadcast_to_dashboards({
                'type': 'screen_data',
                'client_id': client_id,
                'image_data': data.get('image_data'),
                'mouse_x': data.get('mouse_x'),
                'mouse_y': data.get('mouse_y'),
                'screen_width': data.get('screen_width'),
                'screen_height': data.get('screen_height')
            })

            # 2. Retransmitir a otro cliente si existe un enlace (Peer Projection)
            if client_id in active_relays:
                target_id = active_relays[client_id]
                source_name = connected_clients[client_id].get('name', 'Remoto')
                
                # Crear paquete para el cliente receptor
                relay_packet = data.copy()
                relay_packet['type'] = 'peer_screen_data' # Tipo especial
                relay_packet['source_name'] = source_name
                
                # Enviar al cliente receptor
                await send_command_to_client(target_id, relay_packet)
            
        elif msg_type == 'chat_message':
            print(f"💬 {client_id}: {data['message']}")
            await broadcast_to_dashboards({
                'type': 'chat_message',
                'client_id': client_id,
                'sender': 'client',
                'message': data['message'],
                'timestamp': datetime.now().isoformat()
            })

        elif msg_type == 'request_admin_screen':
            print(f"🖥️ {client_id} solicita ver la pantalla del admin.")
            await broadcast_to_dashboards({
                'type': 'request_admin_screen',
                'client_id': client_id,
                'client_name': connected_clients[client_id].get('name', 'Cliente desconocido')
            })

        elif msg_type == 'stop_admin_stream':
            print(f"🛑 {client_id} ha detenido la visualización.")

            await broadcast_to_dashboards({
                'type': 'stream_stopped',  # Nuevo tipo de mensaje
                'client_id': client_id
            })

            await broadcast_to_dashboards({
                'type': 'stop_admin_stream',
                'client_id': client_id
            })

        elif msg_type == 'stop_peer_stream':
            # El cliente receptor pide detener la proyección de un compañero
            relays_to_remove = [source for source, target in active_relays.items() if target == client_id]
            for source in relays_to_remove:
                del active_relays[source]
                print(f"🛑 Se cortó la retransmisión de {source} hacia {client_id} por petición del receptor.")
            
        elif msg_type == 'action_completed':
            print(f"✓ Acción completada: {data['action']} en {client_id}")
            if data.get('action') == 'unblock_website':
                await broadcast_to_dashboards({
                    'type': 'site_unblocked',
                    'client_id': client_id,
                    'website': data.get('website')
                })

        # ESTE BLOQUE SOLO DEBE ESTAR UNA VEZ
        elif msg_type == 'admin_screen_data':
            target_client_id = data.get('client_id')
            if target_client_id and target_client_id in connected_clients:
                await send_command_to_client(target_client_id, data)
            else:
                print(f"⚠️ Cliente destino {target_client_id} no encontrado o desconectado")

        elif msg_type == 'client_file_start':
            filename = os.path.basename(data.get('filename', 'unknown_file'))
            home_dir = Path.home()
            upload_dir = home_dir / "ClientUploads" / client_id
            upload_dir.mkdir(parents=True, exist_ok=True)
            filepath = upload_dir / filename
            connected_clients[client_id]['current_upload'] = open(filepath, 'wb')
            print(f"📥 {client_id} está subiendo el archivo: {os.path.abspath(filepath)}")
            
        elif msg_type == 'client_file_chunk':
            if 'current_upload' in connected_clients[client_id]:
                file_handle = connected_clients[client_id]['current_upload']
                chunk_data = base64.b64decode(data['chunk'])
                file_handle.write(chunk_data)
                
        elif msg_type == 'client_file_end':
            if 'current_upload' in connected_clients[client_id]:
                connected_clients[client_id]['current_upload'].close()
                del connected_clients[client_id]['current_upload']
                print(f"✓ Archivo de {client_id} recibido.")

        elif msg_type == 'blocked_list_response':
            await broadcast_to_dashboards({
                'type': 'blocked_list_data',
                'client_id': client_id,
                'sites': data.get('sites', [])
            })
            
        elif msg_type == 'error':
            print(f"❌ Error en {client_id}: {data['message']}")
            
    except Exception as e:
        print(f"Error procesando mensaje: {e}")
# ==================== ENDPOINTS REST ====================

@app.get("/")
async def root():
    return {
        "message": "Remote Admin API Integrado",
        "version": "2.0.0",
        "status": "running"
    }

class RelayRequest(BaseModel):
    source_id: str
    target_id: str

@app.post("/api/command/start-relay")
async def start_relay(request: RelayRequest):
    """Configura el servidor para retransmitir la pantalla de Source a Target"""
    if request.source_id not in connected_clients or request.target_id not in connected_clients:
        return {'success': False, 'error': 'Uno de los clientes no está conectado'}
    
    # Guardar la relación
    active_relays[request.source_id] = request.target_id
    
    # Iniciar el streaming en el emisor (si no estaba ya)
    await send_command_to_client(request.source_id, {'type': 'start_streaming'})
    
    print(f"🔗 Enlace creado: {request.source_id} -> {request.target_id}")
    return {'success': True, 'message': 'Retransmisión iniciada'}

@app.post("/api/command/stop-relay")
async def stop_relay(request: RelayRequest):
    """Detiene la retransmisión"""
    if request.source_id in active_relays:
        del active_relays[request.source_id]
        
    # Opcional: Detener streaming del emisor si nadie más ve
    # await send_command_to_client(request.source_id, {'type': 'stop_streaming'})
    await broadcast_to_dashboards({
        'type': 'stream_stopped',
        'client_id': request.target_id # El receptor debe limpiar su pantalla
    })
    
    print(f"🔗 Enlace detenido: {request.source_id}")
    return {'success': True, 'message': 'Retransmisión detenida'}

@app.get("/api/clients")
async def get_clients():
    """Obtiene lista de clientes conectados"""
    clients_list = [
        {
            "id": client_id,
            "name": info.get("name", client_id),
            "ip": info.get("ip", "Unknown"),
            "status": "connected",
            "permissions": list(info.get("permissions", {}).keys()),
            "connected_at": info.get("connected_at", "")
        }
        for client_id, info in connected_clients.items()
    ]
    
    return {
        "success": True,
        "clients": clients_list,
        "total": len(clients_list)
    }

@app.post("/api/command/screen-view")
async def screen_view(request: CommandRequest):
    """Solicita ver pantalla del cliente"""
    if request.client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}
    
    command = {'type': 'capture_screen'}
    return await send_command_to_client(request.client_id, command)

@app.post("/api/command/chat")
async def send_chat(message: ChatMessage):
    """Envía mensaje de chat"""
    if message.client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}
    
    command = {
        'type': 'chat_message',
        'sender': 'server',
        'message': message.message,
        'timestamp': datetime.now().isoformat()
    }
    return await send_command_to_client(message.client_id, command)

@app.post("/api/command/lock-input")
async def lock_input(request: CommandRequest):
    """Bloquea entrada del cliente"""
    if request.client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}
    
    command = {'type': 'lock_input'}
    return await send_command_to_client(request.client_id, command)

@app.post("/api/command/unlock-input")
async def unlock_input(request: CommandRequest):
    """Desbloquea entrada del cliente"""
    if request.client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}
    
    command = {'type': 'unlock_input'}
    return await send_command_to_client(request.client_id, command)

@app.post("/api/command/upload-file")
async def upload_file_to_client(
    client_id: str = Form(...), 
    file: UploadFile = File(...)
):
    """Recibe un archivo del dashboard y lo retransmite al cliente"""
    if client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}

    websocket = connected_clients[client_id]['websocket']
    
    try:
        # 2. INFORMAR AL CLIENTE QUE INICIE
        await websocket.send_json({
            'type': 'file_transfer_start',
            'filename': file.filename,
            'filesize': file.size  # (Opcional, para UI)
        })
        
        # 3. LEER Y ENVIAR EN TROZOS
        chunk_size = 4096 # 4KB por trozo
        while chunk := await file.read(chunk_size):
            chunk_base64 = base64.b64encode(chunk).decode('utf-8')
            await websocket.send_json({
                'type': 'file_transfer_chunk',
                'chunk': chunk_base64
            })
            
        # 4. INFORMAR AL CLIENTE QUE TERMINE
        await websocket.send_json({ 'type': 'file_transfer_end' })
        
        print(f"✓ Archivo '{file.filename}' enviado a {client_id}")
        return {'success': True, 'message': 'Archivo enviado correctamente'}
        
    except Exception as e:
        print(f"❌ Error enviando archivo: {e}")
        return {'success': False, 'error': str(e)}

@app.post("/api/command/shutdown")
async def shutdown_client(request: CommandRequest):
    """Apaga el PC del cliente"""
    if request.client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}
    
    command = {'type': 'shutdown'}
    return await send_command_to_client(request.client_id, command)

@app.post("/api/command/block-websites")
async def block_websites(request: WebsiteBlock):
    """Bloquea sitios web"""
    if request.client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}
    
    command = {
        'type': 'block_websites',
        'websites': request.websites
    }
    return await send_command_to_client(request.client_id, command)

@app.post("/api/command/unblock-website")
async def unblock_website_endpoint(request: UnblockRequest):
    """Desbloquea un sitio web específico en el cliente"""
    if request.client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}
    
    command = {
        'type': 'unblock_website',
        'website': request.website
    }
    return await send_command_to_client(request.client_id, command)

@app.post("/api/command/ping-control")
async def ping_control(request: PingControl):
    """Controla ping"""
    if request.client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}

    command = {
        'type': 'ping_control',
        'allow': request.allow
    }
    return await send_command_to_client(request.client_id, command)


@app.post("/api/command/start-streaming")
async def start_streaming(request: CommandRequest):
    """Inicia el streaming de pantalla en el cliente"""
    if request.client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}
    
    command = {'type': 'start_streaming'}
    return await send_command_to_client(request.client_id, command)


@app.post("/api/command/stop-streaming")
async def stop_streaming(request: CommandRequest):
    """Detiene el streaming de pantalla en el cliente"""
    if request.client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}
    
    command = {'type': 'stop_streaming'}
    return await send_command_to_client(request.client_id, command)

@app.get("/api/clients/{client_id}/blocked-sites")
async def get_blocked_sites(client_id: str):
    """Solicita al cliente su lista actual de sitios bloqueados."""
    if client_id not in connected_clients:
        return {'success': False, 'error': 'Cliente no conectado'}
    
    command = {'type': 'get_blocked_list'}
    # Esto solo envía el comando, la respuesta vendrá por WebSocket
    return await send_command_to_client(client_id, command)

# ==================== WEBSOCKETS ====================

@app.websocket("/ws/client")
async def handle_admin_client(websocket: WebSocket):
    """Maneja conexiones de clientes Python (admin)"""
    await websocket.accept()
    client_id = None
    try:
        # 1. Esperar registro
        register_msg = await websocket.receive_json()
        
        if register_msg.get('type') == 'register':
            client_id = register_msg['client_id']
            client_name = register_msg['client_name']
            # Obtener IP del objeto websocket de FastAPI
            client_ip = websocket.client.host 
            
            connected_clients[client_id] = {
                'websocket': websocket, # Guardamos el websocket de FastAPI
                'name': client_name,
                'ip': client_ip,
                'permissions': {},
                'connected_at': datetime.now().isoformat()
            }
            
            print(f"✓ Cliente conectado: {client_name} ({client_ip})")
            
            await websocket.send_json({
                'type': 'registered',
                'status': 'success',
                'message': f'Conectado al servidor como {client_name}'
            })
            
            # Avisar a los dashboards
            await broadcast_to_dashboards({
                'type': 'client_connected',
                'client_id': client_id,
                'client_info': { # Enviar info completa para no hacer otra llamada
                    "id": client_id,
                    "name": client_name,
                    "ip": client_ip,
                    "status": "connected",
                    "permissions": [],
                    "connected_at": connected_clients[client_id]['connected_at']
                }
            })
            
            # 2. Loop de escucha de mensajes
            while True:
                data = await websocket.receive_json()
                await process_client_message(client_id, data)
                
    except WebSocketDisconnect:
        print(f"✗ Cliente desconectado: {client_id}")
    except Exception as e:
        print(f"Error con cliente {client_id}: {e}")
    finally:
        if client_id and client_id in connected_clients:
            del connected_clients[client_id]
            # Usar asyncio.create_task para "fire-and-forget"
            asyncio.create_task(broadcast_to_dashboards({
                'type': 'client_disconnected',
                'client_id': client_id
            }))


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket para dashboards React"""
    try:
        await websocket.accept()
        active_websockets.append(websocket)
        print("📱 Dashboard conectado via WebSocket")
    except Exception as e:
        print(f"❌ Error aceptando WebSocket: {e}")
        return
    
    try:
        # Enviar estado inicial
        clients_list = [
            {
                "id": cid,
                "name": info.get("name", cid),
                "ip": info.get("ip", "Unknown"),
                "status": "connected",
                "permissions": list(info.get("permissions", {}).keys()),
                "connected_at": info.get("connected_at", "")
            }
            for cid, info in connected_clients.items()
        ]
        
        print(f"📤 Enviando {len(clients_list)} clientes al dashboard")
        await websocket.send_json({
            "type": "initial_state",
            "clients": clients_list,
            "timestamp": datetime.now().isoformat()
        })
        
        while True:
            # Mantener la conexión viva, esperando mensajes (ej. ping)
            data = await websocket.receive_text()
            message = json.loads(data)

            msg_type = message.get("type")
            
            if msg_type == "ping":
                await websocket.send_json({"type": "pong"})

            elif msg_type == "admin_screen_data":
                target_client_id = message.get('client_id')
                if target_client_id and target_client_id in connected_clients:
                    # Retransmitir al cliente específico
                    await send_command_to_client(target_client_id, message)

            elif msg_type == "admin_stop_sharing":
                target_client_id = message.get('client_id')
                if target_client_id and target_client_id in connected_clients:
                    # Avisar al cliente que el admin cortó el stream
                    await send_command_to_client(target_client_id, {'type': 'admin_stop_sharing'})
            
            elif msg_type == "admin_reject_request":
                target_client_id = message.get('client_id')
                if target_client_id and target_client_id in connected_clients:
                    # Avisar al cliente que fue rechazado
                    await send_command_to_client(target_client_id, {'type': 'admin_reject_request'})
                
    except WebSocketDisconnect:
        print("📱 Dashboard desconectado")
    except Exception as e:
        print(f"❌ Error en WebSocket del dashboard: {e}")
    finally:
        if websocket in active_websockets:
            active_websockets.remove(websocket)

# ==================== HEALTH CHECK ====================

@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "timestamp": datetime.now().isoformat(),
        "connected_clients": len(connected_clients),
        "active_websockets": len(active_websockets),
        "integrated_mode": True
    }

# ==================== STARTUP ====================

@app.on_event("startup")
async def startup_event():
    """Mensaje de inicio"""
    # Llama a la función para obtener la IP dinámicamente
    host_ip = get_local_ip()
    
    print("="*60)
    print("🚀 SERVIDOR INTEGRADO INICIADO")
    print("="*60)
    
    # Imprime la IP dinámica en los mensajes
    print(f"📍 IP de la red local: http://{host_ip}:8000")
    print(f"   - Dashboard WS: ws://{host_ip}:8000/ws")
    print(f"   - Cliente Admin WS: ws://{host_ip}:8000/ws/client")
    print("✓ Listo para recibir conexiones")
    print("="*60)
# ==================== MAIN ====================

if __name__ == "__main__":
    print("Iniciando servidor...")
    #host_ip = get_local_ip()
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        log_level="info"
    )