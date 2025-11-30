import threading
import time
import queue

# --- Estrutura de Dados ---

class Mensagem:
    """
    Representa uma mensagem no sistema distribuído, carregando o 
    timestamp de Lamport do processo remetente.
    """
    def __init__(self, remetente_id, timestamp_lamport):
        self.remetente_id = remetente_id
        self.timestamp_lamport = timestamp_lamport

# --- Classe do Processo ---

class Processo(threading.Thread):
    """
    Representa um Processo individual no sistema, com seu relógio lógico 
    e capacidade de enviar/receber mensagens.
    """
    def __init__(self, id, todos_os_processos):
        # Inicializa a thread (Processo)
        super().__init__()
        self.id = id
        self.relogio = 0  # Relógio lógico de Lamport, inicializado em 0
        self.caixa_de_entrada = queue.Queue() # Fila para receber mensagens (simula a rede)
        self.todos_os_processos = todos_os_processos
        self._stop_event = threading.Event() # Flag para controlar a parada da thread

    def get_caixa_de_entrada(self):
        """Retorna a fila de mensagens para que outros processos possam enviar."""
        return self.caixa_de_entrada

    # O uso de 'lock' garante que apenas uma thread/evento modifique o relógio por vez,
    # simulando a atomicidade do evento no processo.
    
    def evento_interno(self, descricao):
        """
        Simula um evento que ocorre apenas dentro do processo.
        Aplica a Regra 1 de Lamport.
        """
        with threading.Lock():
            self.relogio += 1  # Regra 1: L_i = L_i + 1
            print(f"[P{self.id}]: {descricao:<20} | Clock: {self.relogio}")

    def enviar_mensagem(self, destino_id):
        """
        Simula o envio de uma mensagem para outro processo.
        Aplica as Regras 1 e 2 (Envio).
        """
        with threading.Lock():
            # 1. Aplica Regra 1 (incrementa antes do evento de envio)
            self.relogio += 1
            
            # 2. Cria a mensagem com o timestamp atual (Regra 2 - Envio)
            m = Mensagem(self.id, self.relogio)
            
            print(f"[P{self.id}] -> P{destino_id}: Envia Mensagem (t={m.timestamp_lamport}) | Clock: {self.relogio}")

            # 3. Envia a mensagem (coloca na caixa de entrada do destinatário)
            try:
                # destino_id - 1 porque a lista de processos é base 0, mas os IDs são base 1
                destino = self.todos_os_processos[destino_id - 1]
                destino.get_caixa_de_entrada().put(m)
            except IndexError:
                print(f"[ERRO]: Destino P{destino_id} não encontrado.")

    def receber_mensagem(self, m: Mensagem):
        """
        Simula o recebimento de uma mensagem.
        Aplica a Regra 2 (Recebimento) e Regra 1.
        """
        with threading.Lock():
            t = m.timestamp_lamport
            L_j = self.relogio
            
            # 1. Ajusta o relógio (Regra 2 - Recebimento): L_j = max(L_j, t)
            novo_relogio = max(L_j, t)
            self.relogio = novo_relogio

            # 2. Aplica Regra 1: L_j = L_j + 1
            self.relogio += 1 

            print(f"[P{self.id}] <- P{m.remetente_id}: Recebe Mensagem (t={t}) | Clock: {self.relogio}")

    def run(self):
        """
        O método 'run' é a lógica que a thread executa. 
        Processos que precisam receber mensagens devem escutar a caixa de entrada.
        """
        # Apenas P2 e P3 precisam ficar escutando em loop para receber mensagens a qualquer momento.
        if self.id == 2 or self.id == 3:
            while not self._stop_event.is_set():
                try:
                    # Tenta pegar uma mensagem com um timeout curto (para poder checar _stop_event)
                    m = self.caixa_de_entrada.get(timeout=0.1)
                    if m:
                        self.receber_mensagem(m)
                except queue.Empty:
                    # Sem mensagem, continua o loop e checa a flag de parada
                    continue
                except Exception as e:
                    print(f"Erro no P{self.id} durante a recepção: {e}")
                    break

    def stop(self):
        """Define o evento de parada para encerrar a thread gentilmente."""
        self._stop_event.set()

# --- Simulação Principal ---

def simulacao_lamport():
    print("--- Simulação de Relógios Lógicos de Lamport ---")
    print("Regra 1: Clock = Clock + 1 (para eventos internos/envio)")
    print("Regra 2 (Recebe): Clock = max(Clock, t_msg) + 1\n")

    # Inicializa os processos
    processos = [None] * 3
    processos[0] = Processo(1, processos)  # P1 (índice 0)
    processos[1] = Processo(2, processos)  # P2 (índice 1)
    processos[2] = Processo(3, processos)  # P3 (índice 2)

    # Inicia as threads dos processos 2 e 3 para que possam receber mensagens
    processos[1].start()
    processos[2].start()
    
    # Pequena pausa para garantir que as threads de escuta estejam ativas
    time.sleep(0.1) 

    # --- Execução da Sequência de Eventos Solicitada ---

    # 1. P1: Evento interno.
    print("\n--- Evento 1: P1 interno ---")
    processos[0].evento_interno("Evento interno") 
    time.sleep(0.1) 

    # 2. P2: Envia mensagem para P3.
    print("\n--- Evento 2: P2 envia para P3 ---")
    processos[1].enviar_mensagem(3) 
    time.sleep(0.1) # Pausa para P3 processar o recebimento na sua thread

    # 3. P3: Recebe mensagem de P2. (Processado pela thread de P3)

    # 4. P1: Envia mensagem para P2.
    print("\n--- Evento 4: P1 envia para P2 ---")
    processos[0].enviar_mensagem(2)
    time.sleep(0.1) # Pausa para P2 processar o recebimento na sua thread

    # 5. P3: Evento interno.
    print("\n--- Evento 5: P3 interno ---")
    processos[2].evento_interno("Evento interno") 
    time.sleep(0.1) 

    # 6. P2: Recebe mensagem de P1. (Processado pela thread de P2)

    # 7. P2: Envia mensagem para P1.
    print("\n--- Evento 7: P2 envia para P1 ---")
    processos[1].enviar_mensagem(1) 
    time.sleep(0.1) 

    # 8. P1: Recebe mensagem de P2.
    print("\n--- Evento 8: P1 recebe de P2 ---")
    try:
        # P1 precisa explicitamente verificar sua caixa de entrada, pois não está em um loop 'run'
        m_final = processos[0].get_caixa_de_entrada().get(timeout=0.1)
        if m_final:
             processos[0].receber_mensagem(m_final)
    except queue.Empty:
         print("[P1]: Falha ao receber mensagem final a tempo.")
    
    print("\n--- Finalizando Threads ---")
    # Sinaliza para as threads P2 e P3 pararem
    for p in processos:
        p.stop()
        p.join(timeout=0.5)

    print("\n--- Resumo Final de Relógios ---")
    print(f"Relógio Final P1: {processos[0].relogio}")
    print(f"Relógio Final P2: {processos[1].relogio}")
    print(f"Relógio Final P3: {processos[2].relogio}")

if __name__ == "__main__":
    simulacao_lamport()