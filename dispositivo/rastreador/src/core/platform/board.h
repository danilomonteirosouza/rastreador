// Platform setup: modem model used by TinyGSM and the board pin map.
// Every file that touches the modem or the pins includes this header first.
#pragma once

#ifndef TINY_GSM_RX_BUFFER
#define TINY_GSM_RX_BUFFER 2048
#endif
#ifndef TINY_GSM_MODEM_A7670
#define TINY_GSM_MODEM_A7670
#endif

// LilyGO pin map; the board is selected in utilities.h.
#include "../../../utilities.h"
