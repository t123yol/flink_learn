package NationalContestQuestions

import NationalContestQuestions.NC04.StringToTime
import NationalContestQuestions.NC801.timestampToDateStr
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.configuration.Configuration
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.functions.sink.{RichSinkFunction, SinkFunction}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.ProcessWindowFunction
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Put, Table}
import org.apache.hadoop.hbase.util.Bytes

object NC901 {
  def main(args: Array[String]): Unit = {
    val env =StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("environmentdata")
      .setGroupId("console-consumer-72138")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")
   // val data = env.readTextFile("input/environmentdata.txt")

    val dataStream = data
      .filter(data => data.length >4)
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","")
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC801(arr(1).toInt,arr(5).toDouble,StringToTime(arr(10)))
      })
      .assignAscendingTimestamps(_.inputtime)
      .keyBy(_.base_id)
      .process(new KeyedProcessFunction[Int,NC801,(String,Int,String)] {
        lazy val last = getRuntimeContext.getState(new ValueStateDescriptor[NC801]("last",classOf[NC801]))
        lazy val lastState =getRuntimeContext.getState(new ValueStateDescriptor[Boolean]("lastState",classOf[Boolean]))
        override def processElement(i: NC801, context: KeyedProcessFunction[Int, NC801, (String, Int, String)]#Context, collector: Collector[(String, Int, String)]): Unit = {
          val a = last.value()
          val b = Option(lastState.value()).getOrElse(false)
          if(a != null){
          if(i.temperature > 38.0){
            if(i.inputtime - a.inputtime >= 180000){
              val warning = s"${i.base_id}-${timestampToDateStr(i.inputtime)}"
              collector.collect((warning,i.base_id,timestampToDateStr(i.inputtime)))
              last.update(i)
              lastState.update(true)
            }
          }else{
            lastState.update(false)
            last.update(i)
          }
        }else{
            last.update(i)
          }
        }
      })

    dataStream.addSink(new RichSinkFunction[(String, Int, String)] {
      var conn:Connection = _
      var table:Table = _

      override def open(parameters: Configuration): Unit = {
        val configuration = HBaseConfiguration.create()
        configuration.set("hbase.zookeeper.quorum","chenzepeng5,chenzepeng6,chenzepeng7")
        conn = ConnectionFactory.createConnection(configuration)
        table = conn.getTable(TableName.valueOf("gyflinkresult:EnvTemperatureMonitor"))
      }

      override def invoke(value: (String, Int, String), context: SinkFunction.Context): Unit = {
        val put = new Put(Bytes.toBytes(value._1))
        put.addColumn(Bytes.toBytes("f1"),Bytes.toBytes("rowkey"),Bytes.toBytes(value._1))
        put.addColumn(Bytes.toBytes("f1"),Bytes.toBytes("machine_id"),Bytes.toBytes(value._2))
        put.addColumn(Bytes.toBytes("f1"),Bytes.toBytes("out_warning_time"),Bytes.toBytes(value._3))

        table.put(put)
        println(s"${value._1}")
      }

      override def close(): Unit = {
        if(conn != null){
          conn.close()
        }
        if(table!=null){
          table.close()
        }
      }
    })

    env.execute()
  }
}
