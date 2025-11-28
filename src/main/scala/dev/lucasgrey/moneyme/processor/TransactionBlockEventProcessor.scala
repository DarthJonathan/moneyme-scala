package dev.lucasgrey.moneyme.processor

import akka.actor.typed.ActorSystem
import akka.cluster.sharding.typed.scaladsl.ShardedDaemonProcess
import akka.persistence.cassandra.query.scaladsl.CassandraReadJournal
import akka.projection.eventsourced.scaladsl.EventSourcedProvider
import akka.projection.slick.SlickProjection
import akka.projection.{ProjectionBehavior, ProjectionId}
import dev.lucasgrey.moneyme.actors.block.event.BlockEvents.BlockEvent
import dev.lucasgrey.moneyme.actors.block.BlockActor
import dev.lucasgrey.moneyme.processor.handler.TransactionEventReadSideHandler
import dev.lucasgrey.moneyme.utils.PostgresProfileExtended
import slick.basic.DatabaseConfig

import scala.concurrent.ExecutionContext

class TransactionBlockEventProcessor(
  dbConfig: DatabaseConfig[PostgresProfileExtended],
  transactionEventReadSideHandler: TransactionEventReadSideHandler
)(implicit val actorSystem: ActorSystem[Nothing], val executionContext: ExecutionContext) {

  val projectionId = "Transaction"
  val projectionKey = "blocks"
  val READ_SIDE_ID = "transactions"

  def sourcedProvider(tag: String) = {
    EventSourcedProvider
      .eventsByTag[BlockEvent](actorSystem, readJournalPluginId = CassandraReadJournal.Identifier, tag = tag)
  }

  def projection(tag: String) = {
    SlickProjection.atLeastOnce(
      projectionId = ProjectionId(projectionId, projectionKey),
      sourcedProvider(tag),
      dbConfig,
      handler = () => transactionEventReadSideHandler)
  }

  ShardedDaemonProcess(actorSystem).init[ProjectionBehavior.Command] (
    name = READ_SIDE_ID,
    numberOfInstances = BlockActor.tags.size,
    behaviorFactory = (i: Int) => ProjectionBehavior(projection(BlockActor.tags(i))),
    stopMessage = ProjectionBehavior.Stop
  )
}
