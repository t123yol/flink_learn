package AggergationTransformation

import AggergationTransformation.min.MyKeySelector
import BoundedData.Event
import org.apache.flink.api.java.functions.KeySelector
import org.apache.flink.streaming.api.scala._

object sum {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(4)
    val stream = env.fromElements(Event("mary","./cart",1000L),
      Event("bob","./home",2000L),
      Event("ai","./opt",4000L),
      Event("mary","./opt",5000L),
      Event("mary","./optid=1",6000L),
      Event("mary","./uta",3000L))

    //sum()：在输入流上，对指定的字段做叠加求和的操作。

    stream.keyBy(new MyKeySelector()).sum("timestamp").print()
    env.execute()
}
  class MyKeySelector() extends KeySelector[Event,String]{
    override def getKey(in:Event):String = in.user
  }
}
