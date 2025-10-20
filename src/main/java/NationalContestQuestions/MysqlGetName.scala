package NationalContestQuestions

import org.apache.flink.api.common.typeinfo.BasicTypeInfo
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.api.scala.typeutils.Types
import org.apache.flink.connector.jdbc.JdbcInputFormat.JdbcInputFormatBuilder
import org.apache.flink.streaming.api.scala._
case class name(id:Int,name:String)
object MysqlGetName {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val user_info = new JdbcInputFormatBuilder()
      .setDrivername("com.mysql.jdbc.Driver")
      .setDBUrl("jdbc:mysql://chenzepeng5:3306/shtd_industry")
      .setPassword("064095")
      .setUsername("root")
      .setQuery("select * from producerecord")
      .setRowTypeInfo(new RowTypeInfo(BasicTypeInfo.STRING_TYPE_INFO))
      .finish()

    val name = env.createInput(user_info).map(data => (data.getField(0).asInstanceOf[Int],data.getField(1).asInstanceOf[String])).print()



    env.execute()
  }
}
