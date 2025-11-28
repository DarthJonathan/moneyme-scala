package dev.lucasgrey.moneyme.dao.height

import java.time.Instant

case class BlockHeightData(
  height: Long,
  timestamp: Instant
)