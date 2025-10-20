package KeyedState

import org.apache.flink.api.common.state.{ListState, ListStateDescriptor}
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector
import scala.collection.convert.ImplicitConversions._
//ListState:将需要保存的数据，以列表（List）的形式组织起来,换而言之，就是可以保存多个数据，保存形式为列表

object ListState {
  def main(args: Array[String]): Unit = {
     val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val stream1 = env.fromElements(
      ("a","stream1",1000L),
      ("b","stream1",2000L),
      ("d","stream1",3000L),
      ("c","stream1",4000L)
    ).assignAscendingTimestamps(_._3)

    val stream2 = env.fromElements(
      ("a","stream2",5000L),
      ("b","stream2",6000L),
      ("c","stream2",7000L),
      ("d","stream2",8000L)
    ).assignAscendingTimestamps(_._3)

    //连接两条流
    stream1.keyBy(_._1)
      .connect(stream2.keyBy((_._1)))
      .process(new ListStated)
      .print()
    env.execute()
  }
  class ListStated extends CoProcessFunction[(String,String,Long),(String,String,Long),String]{
//定义列表状态，保存数据流1中已经到达的数据
    lazy val streamListState1:ListState[(String,String,Long)] = getRuntimeContext.getListState(new ListStateDescriptor[(String, String, Long)]("list-state1",classOf[(String,String,Long)]))
    //保存数据流2中已经到达的数据
    lazy val streamListState2:ListState[(String,String,Long)] = getRuntimeContext.getListState(new ListStateDescriptor[(String, String, Long)]("list-state1",classOf[(String,String,Long)]))

    override def processElement1(in1: (String, String, Long), context: CoProcessFunction[(String, String, Long), (String, String, Long), String]#Context, collector: Collector[String]): Unit = {
      //直接添加列表状态中
      streamListState1.add(in1)
      // 遍历另一条流中已经达到的所有数据，输出配对信息
      for (in2 <- streamListState2.get()){
        if(in2 ._1 == in1._1)
        collector.collect(in1 + "=>" + in2)
      }
    }

    override def processElement2(in2: (String, String, Long), context: CoProcessFunction[(String, String, Long), (String, String, Long), String]#Context, collector: Collector[String]): Unit = {

      streamListState2.add(in2)
      // 遍历另一条流中已经达到的所有数据，输出配对信息
      for (in1 <- streamListState1.get()){
        if(in1._1 == in2._1)
        collector.collect(in1 + "=>" + in2)
      }
    }
  }
}
