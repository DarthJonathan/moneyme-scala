package dev.lucasgrey.moneyme.actors.block.command

import akka.actor.typed.ActorRef
import akka.persistence.typed.scaladsl.Effect
import dev.lucasgrey.moneyme.actors.block.event.BlockEvents.BlockEvent
import dev.lucasgrey.moneyme.actors.block.state.{BlockState, Initialized}
import dev.lucasgrey.moneyme.FlowIndexerApplication.registerBlockCmdHandler.handleRegisterBlock
import dev.lucasgrey.moneyme.FlowIndexerApplication.forceSyncBlockCmdHandler.handleForceSyncBlock
import dev.lucasgrey.moneyme.model.{FlowBlock, FlowBlockHeader, FlowTransaction}
import dev.lucasgrey.moneyme.utils.ActorInspection.{InspectCommandWrapper, InspectableEntity}

object BlockCommands {

  sealed trait BlockCommand extends InspectableEntity

  final case class BlockExistsCmd(replyTo: ActorRef[Boolean]) extends BlockCommand
  final case class RegisterBlock(block: FlowBlock, transactionList: List[FlowTransaction]) extends BlockCommand

  final case class ForceSyncBlock(block: FlowBlock, transactionList: List[FlowTransaction]) extends BlockCommand

  type BlockCommandHandler = (BlockState, InspectableEntity) => Effect[BlockEvent, BlockState]

  val blockCommandHandler: BlockCommandHandler = InspectCommandWrapper((state, cmd) => {
      cmd match {
        case cmd: BlockExistsCmd => Effect.reply(cmd.replyTo)(state.isInstanceOf[Initialized])
        case cmd: RegisterBlock => handleRegisterBlock(state, cmd)
        case cmd: ForceSyncBlock => handleForceSyncBlock(state, cmd)
        case _ => throw new RuntimeException("Unhandled block command!")
      }
    })
}
