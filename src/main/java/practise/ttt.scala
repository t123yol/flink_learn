package practise

import org.apache.flink.streaming.api.scala._

case class etl(id:Int,cons:String,consaa:String,status:Int,final_total_amount:Long,feight_fee:Long,create_time:String,operate_time:String)
object ttt {
  def main(args: Array[String]): Unit = {
     val env = StreamExecutionEnvironment.getExecutionEnvironment
      env.setParallelism(1)

    val data = env.readTextFile("input/1111.txt")

    val dataStream = data
      .filter(line => !(line.startsWith("I,\"id\"") || line.startsWith("I,\"id\"")))
      .map(data =>{
        val arr = data.split(",").map(_.replace("\"",""))
        if(arr(0) == "I" && arr.length >= 5){
          for (i <- 0 to arr.length-1){
            if(arr(i) == "")
              arr(i) = "null"
          }

        }
      }).print()
    env.execute()
  }
}
