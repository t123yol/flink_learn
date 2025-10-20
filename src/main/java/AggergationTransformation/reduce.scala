package AggergationTransformation

import BoundedData.Event
import org.apache.flink.api.common.functions.ReduceFunction
import org.apache.flink.streaming.api.scala._

//归约聚合reduce,ReduceFunction 接口里需要实现 reduce()方法，这个方法接收两个输入事件，经过转换处
//理之后输出一个相同类型的事件；所以，对于一组数据，我们可以先取两个进行合并，然后再
//将合并的结果看作一个数据、再跟后面的数据合并，最终会将它“简化”成唯一的一个数据，
object reduce {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    val stream = env.fromElements(Event("mary","./cart",1000L),
      Event("bob","./home",2000L),
      Event("bob","./home",3000L),
      Event("ai","./opt",4000L),
      Event("mary","./opt",5000L),
      Event("mary","./optid=1",6000L),
      Event("mary","./uta",3000L))

    //reduce归约聚合
    //统计当前点击数最多的用户
    stream.map(data => (data.user,1L))
      .keyBy(_._1)
      .reduce(new MySum())//统计每个用户的点击数
      .keyBy(data => true)//将所有数据按照同样的key分到同一个组中
      .reduce((state,data)=>if (data._2 >= state._2) data else state)//选取当前最活跃的用户
      .print()

    env.execute()
  }
  class MySum() extends ReduceFunction[(String,Long)]{
    override def reduce(t: (String,Long), t1: (String,Long)): (String,Long) = (t._1 ,t._2 + t1._2)
  }
}
