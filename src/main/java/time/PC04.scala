package time

import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.configuration.Configuration
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.sink.{RichSinkFunction, SinkFunction}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.WindowFunction
import org.apache.flink.streaming.api.windowing.assigners.{TumblingEventTimeWindows, TumblingProcessingTimeWindows}
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Put, Table}
import org.apache.hadoop.hbase.util.Bytes

import java.text.SimpleDateFormat
case class PC04(id:Long,machine_id:Int,start_time:Long,state:Int)
object PC04 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("ChangeRecord")
      .setGroupId("ChangeRecord")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")

    val dataStream =
      data
      .filter(data =>{data.length > 4 && data.startsWith("P")})
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "0"
            }
        }
        PC04(arr(1).toLong,arr(2).toInt,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(5)).getTime,arr(10).toInt)
      }).assignAscendingTimestamps(_.start_time)
      .filter(data => data.state == 1)
      .map(data => (data.machine_id,1))

    val a =dataStream.keyBy(_._1)
      .window(TumblingProcessingTimeWindows.of(Time.minutes(5)))
      .aggregate(new agg,new win)

    a.addSink(new hbase)
    a.print("hbase")
    env.execute()

  }
  class agg extends AggregateFunction[(Int,Int),(Int,Int),(Int,Int)] {
    override def createAccumulator(): (Int, Int) = (0,0)

    override def add(in: (Int, Int), acc: (Int, Int)): (Int, Int) = (in._1,acc._2+in._2)

    override def getResult(acc: (Int, Int)): (Int, Int) ={
      println(s"${acc._1}-${acc._2}")
      (acc._1,acc._2)
    }

    override def merge(acc: (Int, Int), acc1: (Int, Int)): (Int, Int) = ???
  }
  class win extends WindowFunction[(Int,Int),(String,Int,Int),Int,TimeWindow] {
    override def apply(key: Int, window: TimeWindow, input: Iterable[(Int, Int)], out: Collector[(String, Int, Int)]): Unit = {
      val (machine_id,count) = input.last
      val format = window.getEnd
      val time = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS").format(format)
      val rokey = s"${machine_id}-${time}"
      out.collect(rokey,machine_id,count)
    }
  }

  class hbase extends RichSinkFunction[(String,Int,Int)]{
    var conn:Connection = _
    var table:Table = _

    override def open(parameters: Configuration): Unit = {
      val configuration =HBaseConfiguration.create()
      configuration.set("hbase.zookeeper,quorum","chenzepeng5,chenzepeng6,chenzepeng7")
      conn = ConnectionFactory.createConnection(configuration)
      table = conn.getTable(TableName.valueOf("gyflinkresult:Produce5minAgg"))
    }

    override def invoke(value: (String, Int, Int), context: SinkFunction.Context): Unit = {
      val put = new Put(Bytes.toBytes(value._1))
            put.addColumn(Bytes.toBytes("f1"),Bytes.toBytes("machine_id"),Bytes.toBytes(value._2.toString))
      put.addColumn(Bytes.toBytes("f1"),Bytes.toBytes("total_produce"),Bytes.toBytes(value._3.toString))
      table.put(put)
    }
  }
}
