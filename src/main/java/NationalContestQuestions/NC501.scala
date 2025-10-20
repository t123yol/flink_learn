package NationalContestQuestions

import NationalContestQuestions.NC04.StringToTime
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.configuration.Configuration
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer

import org.apache.flink.streaming.api.functions.sink.{RichSinkFunction, SinkFunction}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.{ProcessWindowFunction, WindowFunction}
import org.apache.flink.streaming.api.windowing.assigners.{TumblingEventTimeWindows, TumblingProcessingTimeWindows}
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Put, Table}
import org.apache.hadoop.hbase.util.Bytes

import java.text.SimpleDateFormat

object NC501 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("producerecord")
      .setGroupId("console-consumer-72138")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")
   // val data = env.readTextFile("input/producerecord.txt")

    val dataStream = data
      .filter(data => data.length>4)
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
        arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "0"
          }
        }
        NC04(arr(0).toInt,arr(1).toInt,arr(2).toInt,StringToTime(arr(3)),StringToTime(arr(4)),StringToTime(arr(5)),arr(6).toLong,StringToTime(arr(7)),arr(8).toInt,arr(9).toInt)
      })
      .assignAscendingTimestamps(_.start_time)

      val hbase = dataStream.filter(_.state==1)
      .keyBy(_.machine_id)
      .window(TumblingEventTimeWindows.of(Time.minutes(5)))
        .process(new ProcessWindowFunction[NC04,(String,Int,String),Int,TimeWindow] {
          override def process(key: Int, context: Context, elements: Iterable[NC04], out: Collector[(String, Int, String)]): Unit = {
            val total = elements.size
            val win = context.window.getEnd
            val time = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS").format(win)
            val rowkey = s"${key}-${time}"
            out.collect((rowkey,total,time))
          }
        })
        hbase.print()
        hbase.disableChaining().addSink(new RichSinkFunction[(String, Int, String)] {
          var conn: Connection = _
          var table:Table =_
          override def open(parameters: Configuration): Unit = {
            val configuration = HBaseConfiguration.create()
            configuration.set("hbase.zookeeper.quorum","chenzepeng5,chenzepeng6,chenzepeng7")
            conn = ConnectionFactory.createConnection(configuration)
            table = conn.getTable(TableName.valueOf("gyflinkresult:Produce5minAgg"))
          }

          override def invoke(value: (String, Int, String), context: SinkFunction.Context): Unit = {
            val put = new Put(Bytes.toBytes(value._1))
            put.addColumn(Bytes.toBytes("f1"),Bytes.toBytes("rowkey"),Bytes.toBytes(value._1))
            put.addColumn(Bytes.toBytes("f1"),Bytes.toBytes("machine_id"),Bytes.toBytes(value._2))
            put.addColumn(Bytes.toBytes("f1"),Bytes.toBytes("total_produce"),Bytes.toBytes(value._3))

            println(s"${value._1}")
            table.put(put)
          }

          override def close(): Unit = {
            if(table != null){
              table.close()
            }
            if(conn != null){
              conn.close()
            }
          }
        })
    env.execute()
  }
  class agg extends AggregateFunction[NC04,(Int,Int),(Int,Int)]{

    override def createAccumulator(): (Int, Int) = (0,0)

    override def add(in: NC04, acc: (Int, Int)): (Int, Int) = (in.machine_id,acc._2+1)

    override def getResult(acc: (Int, Int)): (Int, Int) = (acc._1,acc._2)

    override def merge(acc: (Int, Int), acc1: (Int, Int)): (Int, Int) = ???
  }

  class win extends ProcessWindowFunction[(Int,Int),(String,Int,Int),Int,TimeWindow]{
    override def process(key: Int, context: Context, elements: Iterable[(Int, Int)], out: Collector[(String, Int, Int)]): Unit = {
      val win =context.window.getEnd
      val (id,total) = elements.iterator.next()
      val timestr = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS").format(win)
      out.collect((timestr,id,total))
    }
  }
}
