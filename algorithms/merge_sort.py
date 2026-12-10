def merge(l1: list,l2: list) -> list:
     l3 = []
     i = 0
     j = 0
     while i < len(l1) and j< len(l2):
            if l1[i] <= l2[j]:
                 l3.append(l1[i])
                 i=i+1
            else:
                 l3.append(l2[j])
                 j=j+1

     l3.extend(l2[j:])
     l3.extend(l1[i:])
     
     return l3                                               

def merge_sort(lst: list) ->list: 
     if len(lst)<=1: 
          return lst[:]
     else:        
          length = len(lst)//2
          l1 = lst[:length]
          l2 = lst[length:]
          return merge(merge_sort(l1),merge_sort(l2))

   