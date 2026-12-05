// Porta: fonte de posição (GNSS do modem, módulo GPS externo...).
#pragma once

#include "../core/geo_position.h"

class IPositionProvider {
 public:
  virtual ~IPositionProvider() = default;
  /// Liga o receptor; `false` se não respondeu.
  virtual bool powerOn() = 0;
  /// Lê a posição atual; `false` enquanto não houver fix válido.
  virtual bool read(GeoPosition& out) = 0;
};
