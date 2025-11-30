# 💻 Trabalho Prático - AP2: Mecanismos de Confiabilidade em Sistemas Distribuídos

Este repositório contém o Trabalho Prático (T.P) referente à disciplina de Sistemas Distribuídos, focado na aplicação e análise de conceitos de tolerância a falhas, sincronização lógica e controle de concorrência.

O projeto inclui:
1.  **Respostas Teóricas** sobre algoritmos e conceitos (Aulas 9 a 15).
2.  **Implementação em Python** do Algoritmo de Relógios Lógicos de Lamport.
3.  **Análise aprofundada** de um estudo de caso (Google Docs) sobre Controle de Concorrência Otimista.

---

## 🛠️ Seção A: Implementação Prática (Relógios de Lamport)

A tarefa prática consiste na simulação do **Algoritmo de Relógios Lógicos de Lamport** para ordenar eventos em um sistema assíncrono com 3 processos (P1, P2, P3).

### ⚙️ Como Executar a Simulação

O código foi implementado em Python e utiliza o módulo `threading` para simular a concorrência entre os processos.

**1. Pré-requisito:**
```bash
python --version 
# Deve ser Python 3.x