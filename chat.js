document.addEventListener("DOMContentLoaded", () => {
    
    // --- VARIABLES DE ESTADO ---
    let isStreamActive = false; // Si nosotros solicitamos ver
    let forcedStop = false;     // <--- NUEVO: Si el usuario cerró manualmente la ventana

    // --- LÓGICA DE PESTAÑAS ---
    const tabButtons = document.querySelectorAll(".tab-button");
    const tabContents = document.querySelectorAll(".tab-content");
    tabButtons.forEach(button => {
        button.onclick = () => {
            tabButtons.forEach(btn => btn.classList.remove("active"));
            tabContents.forEach(content => content.classList.remove("active"));
            button.classList.add("active");
            document.getElementById(button.dataset.tab).classList.add("active");
        };
    });

    // --- LÓGICA DE CHAT (WebSocket 1) ---
    const chatWS = new WebSocket("ws://localhost:8767");
    const chatStatus = document.getElementById("status");
    const chatMessages = document.getElementById("chat-messages");
    const chatInput = document.getElementById("message-input");
    const sendButton = document.getElementById("send-button");
    // const lockOverlay = document.getElementById("lock-screen-overlay"); // Si usas bloqueo

    function addChatMessage(sender, text, timestamp) {
        const msgDiv = document.createElement("div");
        msgDiv.classList.add("message", sender);
        const textNode = document.createElement("p");
        textNode.textContent = text;
        const timeNode = document.createElement("span");
        timeNode.classList.add("timestamp");
        timeNode.textContent = timestamp;
        msgDiv.appendChild(textNode);
        msgDiv.appendChild(timeNode);
        chatMessages.appendChild(msgDiv);
        chatMessages.scrollTop = chatMessages.scrollHeight;
    }

    chatWS.onopen = () => { chatStatus.textContent = "Conectado"; chatStatus.style.color = "#43b581"; };
    chatWS.onclose = () => { chatStatus.textContent = "Desconectado"; chatStatus.style.color = "#f04747"; };
    chatWS.onerror = (err) => console.error("Chat WebSocket Error:", err);
    
    chatWS.onmessage = (event) => {
        try {
            const data = JSON.parse(event.data);
            if (data.type === 'chat_message' || (data.message && data.sender)) {
                addChatMessage(data.sender || 'server', data.message, data.timestamp);
            }
            else if (data.type === 'lock_screen_state') {
                const lockOverlay = document.getElementById("lock-screen-overlay");
                if (lockOverlay) lockOverlay.style.display = data.locked ? 'flex' : 'none';
            }
        } catch (e) { addChatMessage("server", event.data, ""); }
    };

    function sendChatMessage() {
        const message = chatInput.value;
        if (message.trim()) {
            const now = new Date();
            const timestamp = now.toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' });
            addChatMessage("client", message, timestamp);
            chatWS.send(message); 
            chatInput.value = "";
        }
    }
    sendButton.onclick = sendChatMessage;
    chatInput.addEventListener("keypress", (e) => { if (e.key === "Enter") sendChatMessage(); });

    // --- SUBIR ARCHIVO ---
    const fileInput = document.getElementById("file-input");
    const uploadButton = document.getElementById("upload-button");
    const uploadStatus = document.getElementById("upload-status");

    uploadButton.onclick = async () => {
        const file = fileInput.files[0];
        if (!file) { uploadStatus.textContent = "Selecciona un archivo."; return; }
        const formData = new FormData(); formData.append("file", file);
        uploadStatus.textContent = "Subiendo...";
        try {
            const response = await fetch("http://localhost:8766/upload", { method: "POST", body: formData });
            const result = await response.text();
            uploadStatus.textContent = response.ok ? `Éxito: ${result}` : `Error: ${result}`;
            if(response.ok) fileInput.value = null;
        } catch (err) { uploadStatus.textContent = "Error de conexión."; }
    };
    
    // --- MONITOR DE VIDEO (WebSocket 2) ---
    const videoWS = new WebSocket("ws://localhost:8768");
    
    const requestStreamButton = document.getElementById("request-stream-button");
    const requestStatus = document.getElementById("monitor-request-status");
    const overlay = document.getElementById("fullscreen-overlay");
    const closeStreamButton = document.getElementById("close-stream-button");
    const streamContainer = document.getElementById("stream-container-fullscreen");
    const streamImage = document.getElementById("stream-image");
    const monitorStatus = document.getElementById("monitor-status"); 
    
    const cursor = document.createElement("div");
    cursor.className = "remote-cursor";
    streamContainer.appendChild(cursor);

    requestStreamButton.onclick = () => {
        isStreamActive = true; 
        forcedStop = false; // <--- RESETEAR AL PEDIR
        chatWS.send(JSON.stringify({ type: 'request_admin_screen' }));
        requestStatus.textContent = "Solicitud enviada...";
        requestStatus.style.color = "#faa61a";
    };

    closeStreamButton.onclick = () => {
        isStreamActive = false; 
        forcedStop = true; // <--- ACTIVAR PARADA MANUAL
        
        // Enviamos la señal, aunque para peer projection lo importante es ocultar localmente
        if (chatWS.readyState === WebSocket.OPEN) {
            chatWS.send(JSON.stringify({ type: 'stop_admin_stream' }));

            chatWS.send(JSON.stringify({ type: 'stop_peer_stream' }));

        }
        overlay.style.display = "none"; 
        streamImage.src = ""; 
        requestStatus.textContent = "Transmisión detenida.";
        requestStatus.style.color = "#99aab5";
    };

    videoWS.onmessage = (event) => {
        try {
            // ---------------------------------

            const data = JSON.parse(event.data);

            if (data.type === 'admin_reject_request') {
                isStreamActive = false; // Resetear estado
                requestStatus.textContent = "El administrador rechazó la solicitud.";
                requestStatus.style.color = "#f04747"; // Rojo
                return;
            }

            if (data.type === 'admin_stop_sharing') {
                overlay.style.display = "none";
                streamImage.src = "";
                requestStatus.textContent = "El administrador finalizó la transmisión.";
                requestStatus.style.color = "#f04747"; // Rojo
                isStreamActive = false;
                return;
            }

            // --- NUEVO FILTRO DE SEGURIDAD ---
            // Si el usuario le dio a cerrar explícitamente, ignoramos todo
            if (forcedStop) return; 
            
            // Verificar si debemos mostrar el video
            const isPeerProjection = data.is_peer === true;

            // Si NO pedí stream Y NO es una proyección forzada, ignorar
            if (!isStreamActive && !isPeerProjection) {
                return; 
            }

            if (isPeerProjection) {
                const title = document.querySelector("#overlay-controls span");
                if (title && data.source_name) {
                    title.textContent = `👀 Viendo pantalla de: ${data.source_name}`;
                }
            }

            // Mostrar overlay si está oculto
            if (overlay.style.display === "none") {
                overlay.style.display = "flex";
                requestStatus.textContent = "Transmisión activa.";
                requestStatus.style.color = "#43b581";
            }

            if (data.image_data) {
                streamImage.src = `data:image/jpeg;base64,${data.image_data}`;
            }
            
            if (data.mouse_x !== undefined && data.screen_width > 0) {
                const img = streamImage;
                const container = streamContainer;
                if (img.clientWidth === 0 || img.clientHeight === 0) return;

                const scaleX = img.clientWidth / data.screen_width;
                const scaleY = img.clientHeight / data.screen_height;
                const offsetX = (container.clientWidth - img.clientWidth) / 2;
                const offsetY = (container.clientHeight - img.clientHeight) / 2;

                const cursorX = (data.mouse_x * scaleX) + offsetX;
                const cursorY = (data.mouse_y * scaleY) + offsetY;
                
                cursor.style.left = `${cursorX}px`;
                cursor.style.top = `${cursorY}px`;
            }
        } catch (e) {
            console.error("Error video:", e);
        }
    };
});