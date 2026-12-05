// Configuração da plataforma: modem usado pelo TinyGSM e mapa de pinos da placa.
// Todo arquivo que usa o modem ou os pinos inclui este cabeçalho primeiro.
#pragma once

#ifndef TINY_GSM_RX_BUFFER
#define TINY_GSM_RX_BUFFER 2048
#endif
#ifndef TINY_GSM_MODEM_A7670
#define TINY_GSM_MODEM_A7670
#endif

// Mapa de pinos das placas LilyGO; a placa usada é escolhida em utilities.h.
#include "../../utilities.h"
