package NationalContestQuestions


import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Table}


class hbase extends RichSinkFunction{
  var conn: Connection= _
  var table:Table = _

  override def open(parameters: Configuration): Unit = {
     val configuration = HBaseConfiguration.create()
    configuration.set("hbase.zookeeper.quorum","chenzepeng5,chenzepeng6.chenzepeng7")
    configuration.set("hbase.zookeeper.property.clientPort","2181")
    conn = ConnectionFactory.createConnection(configuration)

     table = conn.getTable(TableName.valueOf(""))
  }
}
