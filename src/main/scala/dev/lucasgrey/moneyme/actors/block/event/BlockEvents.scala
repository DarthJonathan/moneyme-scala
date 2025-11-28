package dev.lucasgrey.moneyme.actors.block.event

import com.typesafe.scalalogging.StrictLogging
import dev.lucasgrey.moneyme.actors.block.state.{BlockState, Initialized}
import dev.lucasgrey.moneyme.model.{FlowBlock, FlowBlockHeader, FlowTransaction}
import dev.lucasgrey.moneyme.serializable.JsonSerializable

object BlockEvents extends StrictLogging {

  sealed trait BlockEvent extends JsonSerializable
  case class NewBlockRegisteredEvt(height: Long, block: FlowBlock, transactionList: List[FlowTransaction]) extends BlockEvent
  case class ForceSyncBlockEvt(height: Long, block: FlowBlock, transactionList: List[FlowTransaction]) extends BlockEvent

  type BlockEventHandler = (BlockState, BlockEvent) => BlockState

  val blockEventHandler: BlockEventHandler = (_, event) => {
    event match {
      case x: NewBlockRegisteredEvt =>
        logger.info(s"Registered new block height ${x.height}")
        Initialized(
          flowBlock = Some(x.block),
          transactionList = x.transactionList,
        )
      case x: ForceSyncBlockEvt =>
        logger.info(s"Force synced new block height ${x.height}")
        Initialized(
          flowBlock = Some(x.block),
          transactionList = x.transactionList,
        )
      case _ => ???
    }
  }

}